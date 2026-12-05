using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Expressions;
using DynamoDbLite.Serialization;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.SqliteStores.Models;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text.Json;

namespace DynamoDbLite;

public sealed partial class DynamoDbClient
{
    /// <inheritdoc/>
    public async Task<ImportTableResponse> ImportTableAsync(
        ImportTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.S3BucketSource);
        ArgumentNullException.ThrowIfNull(request.TableCreationParameters);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.TableCreationParameters.TableName);

        var tableName = request.TableCreationParameters.TableName;
        var compression = ValidateInputCompressionType(request.InputCompressionType);

        if (request.InputFormat is not null
            && request.InputFormat != InputFormat.DYNAMODB_JSON)
            throw new AmazonDynamoDBException("Only DYNAMODB_JSON import format is supported");

        var s3Bucket = request.S3BucketSource.S3Bucket
            ?? throw new AmazonDynamoDBException("S3BucketSource.S3Bucket is required");

        // Real DynamoDB validates the whole request, table creation parameters included, before
        // it looks at table state or records the import, so an invalid request is rejected with
        // its validation error even when the table exists, and leaves no import record behind.
        var tableParams = request.TableCreationParameters;
        var createTableRequest = new CreateTableRequest
        {
            TableName = tableParams.TableName,
            KeySchema = tableParams.KeySchema,
            AttributeDefinitions = tableParams.AttributeDefinitions,
            ProvisionedThroughput = tableParams.ProvisionedThroughput,
            GlobalSecondaryIndexes = tableParams.GlobalSecondaryIndexes,
        };
        _ = ValidateTableDefinition(createTableRequest);

        if (await store.TableExistsAsync(tableName, cancellationToken))
            throw new ResourceInUseException($"Table already exists: {tableName}");

        var s3KeyPrefix = request.S3BucketSource.S3KeyPrefix ?? string.Empty;
        var format = "DYNAMODB_JSON";
        var importArn = ExportHelper.GenerateImportArn(tableName);
        var startTime = DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);

        var tableCreationJson = request.TableCreationParameters.ToJson();

        await store.CreateImportRecordAsync(
            importArn, tableName, format, compression, s3Bucket, s3KeyPrefix,
            tableCreationJson, startTime, request.ClientToken, cancellationToken);

        // Create the table before importing into it, so another caller cannot create the same
        // table between the check and the creation. A caller that loses that race, or fails to
        // create the table for any other reason, is rejected and, as in real DynamoDB, leaves no
        // import behind.
        try
        {
            _ = await CreateTableAsync(createTableRequest, cancellationToken);
        }
        catch
        {
            await store.DeleteImportRecordAsync(importArn, CancellationToken.None);
            throw;
        }

        // Real DynamoDB completes the import server-side after responding, so the response always
        // reports IN_PROGRESS and the caller polls DescribeImport for the terminal status. There is
        // no server here, so the work runs inline and the record is already terminal by the time
        // the caller can poll. The reported status stays IN_PROGRESS for parity with the API shape.
        await ExecuteImportAsync(importArn, tableParams, s3Bucket, s3KeyPrefix, compression);

        return new ImportTableResponse
        {
            ImportTableDescription = new ImportTableDescription
            {
                ImportArn = importArn,
                ImportStatus = ImportStatus.IN_PROGRESS,
                TableArn = SqliteStore.TableArn(tableName),
                S3BucketSource = request.S3BucketSource,
                InputFormat = InputFormat.DYNAMODB_JSON,
                InputCompressionType = compression,
                TableCreationParameters = request.TableCreationParameters,
                StartTime = DateTime.Parse(startTime, CultureInfo.InvariantCulture)
            },
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private const string ItemValidationMessage =
        "Some of the items failed validation checks and were not imported. Please check CloudWatch error logs for more details.";

    // Real DynamoDB skips and counts an item that fails validation and imports the rest, then ends
    // FAILED with ItemValidationError; the table and the items it imported are kept. A data file
    // that cannot be read stops that file only ("we may skip processing the remaining portion of
    // the object"): it counts as one failed item, so the import still ends FAILED, and the next
    // file is imported. Each skip is logged, in place of the CloudWatch error log.
    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Import failures are reported through the import record's FAILED status, matching the API contract, rather than thrown")]
    private async Task ExecuteImportAsync(
        string importArn, TableCreationParameters tableParams,
        string s3Bucket, string s3KeyPrefix, string compression)
    {
        long importedCount = 0;
        long processedCount = 0;
        long processedBytes = 0;
        long errorCount = 0;
        string? fileFailure = null;

        try
        {
            var basePath = string.IsNullOrEmpty(s3KeyPrefix)
                ? s3Bucket
                : Path.Combine(s3Bucket, s3KeyPrefix);

            // Real DynamoDB fails an import only when the source location itself is missing
            // or inaccessible (FailureCode S3NoSuchBucket) — a valid export that happens to
            // contain zero items imports successfully with 0 items. DynamoDbLite reuses the
            // S3Bucket field as a local path, so the analog of "the source doesn't exist" is
            // the absence of an AWSDynamoDB export directory at the path. A present export
            // with no data files (an empty-table export) is left to import as 0 items.
            if (!Directory.Exists(Path.Combine(basePath, "AWSDynamoDB")))
            {
                var failTime = DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);
                await store.UpdateImportStatusAsync(
                    importArn, "FAILED", failTime, null, null, null, null,
                    "S3NoSuchBucket", "The specified S3 location does not exist");
                return;
            }

            foreach (var filePath in ExportHelper.FindDataFiles(basePath))
            {
                var fileName = Path.GetFileName(filePath);

                if (ImportDataFile.ExplainCompressionMismatch(filePath, compression) is { } mismatch)
                {
                    SkipFile(null, fileName, mismatch);
                    continue;
                }

                using var reader = ImportDataFile.OpenReader(filePath, compression);
                var lineNumber = 0;
                while (true)
                {
                    string? line;
                    try
                    {
                        line = await reader.ReadLineAsync();
                    }
                    catch (Exception ex) when (ImportDataFile.ExplainReadFailure(filePath, compression, ex) is { } failure)
                    {
                        SkipFile(ex, fileName, failure);
                        break;
                    }

                    if (line is null)
                        break;

                    lineNumber++;
                    if (string.IsNullOrWhiteSpace(line))
                        continue;

                    processedCount++;

                    Dictionary<string, AttributeValue> item;
                    try
                    {
                        item = ParseImportItem(line, tableParams);
                    }
                    catch (Exception ex) when (IsInvalidItem(ex))
                    {
                        errorCount++;
                        LogImportItemSkipped(ex, importArn, lineNumber, fileName);
                        continue;
                    }

                    _ = await PutItemAsync(new PutItemRequest
                    {
                        TableName = tableParams.TableName,
                        Item = item
                    });

                    importedCount++;
                }

                // Real DynamoDB reports the size of the source data it processed, uncompressed:
                // its documented example counts every byte of a one-item CSV object, header and
                // newline included, and import is billed on that uncompressed size. The reader's
                // base stream counts the decompressed bytes read.
                processedBytes += reader.BaseStream.Position;
            }

            var endTime = DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);
            if (errorCount == 0)
            {
                await store.UpdateImportStatusAsync(
                    importArn, "COMPLETED", endTime,
                    importedCount, processedCount, processedBytes, 0L, null, null);
            }
            else
            {
                // A file failure is appended so the message names the file and the compression.
                var message = fileFailure is null ? ItemValidationMessage : $"{ItemValidationMessage} {fileFailure}";
                await store.UpdateImportStatusAsync(
                    importArn, "FAILED", endTime,
                    importedCount, processedCount, processedBytes, errorCount, "ItemValidationError", message);
            }
        }
        catch (Exception ex)
        {
            LogImportFailed(ex, importArn);
            try
            {
                var endTime = DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);
                await store.UpdateImportStatusAsync(
                    importArn, "FAILED", endTime,
                    importedCount, processedCount, processedBytes, errorCount, "INTERNAL_ERROR", ex.Message);
            }
            catch (Exception writeEx)
            {
                LogImportStatusWriteFailed(writeEx, importArn, ex.Message);
            }
        }

        void SkipFile(Exception? ex, string fileName, string failure)
        {
            processedCount++;
            errorCount++;
            fileFailure ??= failure;
            LogImportFileSkipped(ex, importArn, fileName, failure);
        }
    }

    // Reads one export line, {"Item":{...}}, as an item carrying the table's key attributes.
    private static Dictionary<string, AttributeValue> ParseImportItem(string line, TableCreationParameters tableParams)
    {
        using var doc = JsonDocument.Parse(line);
        var item = AttributeValueSerializer.Deserialize(doc.RootElement.GetProperty("Item").GetRawText());
        KeyHelper.ValidateKeyTypes(item, tableParams.KeySchema, tableParams.AttributeDefinitions);
        return item;
    }

    // What ParseImportItem throws for a line that is not a valid item: not JSON, not an object,
    // no Item, a malformed attribute value, or a missing or mistyped key.
    private static bool IsInvalidItem(Exception ex) =>
        ex is JsonException or InvalidOperationException or KeyNotFoundException
            or FormatException or NotSupportedException or AmazonDynamoDBException;

    // Real DynamoDB rejects a value outside the InputCompressionType enum at request validation,
    // before any import record exists. Unset means NONE.
    private static string ValidateInputCompressionType(InputCompressionType? compressionType)
    {
        var compression = compressionType?.Value ?? ImportDataFile.None;
        return ImportDataFile.Supported.Contains(compression)
            ? compression
            : throw new AmazonDynamoDBException(
                $"1 validation error detected: Value '{compression}' at 'inputCompressionType' failed to satisfy constraint: Member must satisfy enum value set: [{string.Join(", ", ImportDataFile.Supported)}]")
            {
                ErrorCode = "ValidationException",
            };
    }

    /// <inheritdoc/>
    public async Task<DescribeImportResponse> DescribeImportAsync(
        DescribeImportRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.ImportArn);

        var row = await store.GetImportRecordAsync(request.ImportArn, cancellationToken)
            ?? throw new ResourceNotFoundException($"Import not found: {request.ImportArn}");

        return new DescribeImportResponse
        {
            ImportTableDescription = ToImportDescription(row),
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public async Task<ListImportsResponse> ListImportsAsync(
        ListImportsRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);

        var rows = await store.ListImportRecordsAsync(
            request.TableArn, request.PageSize, request.NextToken, cancellationToken);

        // The store fetches one row beyond PageSize. Its presence is what proves another page
        // exists, so the token is emitted only then: a page that exactly fills the request and
        // exhausts the listing ends it, rather than handing back a token that yields nothing.
        var hasMore = request.PageSize is not null && rows.Count > request.PageSize;
        if (hasMore)
            rows.RemoveAt(rows.Count - 1);

        var summaries = rows.Select(static r => new ImportSummary
        {
            ImportArn = r.ImportArn,
            ImportStatus = r.Status,
            TableArn = SqliteStore.TableArn(r.TableName),
            S3BucketSource = new S3BucketSource { S3Bucket = r.S3Bucket, S3KeyPrefix = r.S3KeyPrefix },
            InputFormat = r.InputFormat,
            StartTime = DateTime.Parse(r.StartTime, CultureInfo.InvariantCulture),
            EndTime = r.EndTime is not null ? DateTime.Parse(r.EndTime, CultureInfo.InvariantCulture) : null
        }).ToList();

        var nextToken = hasMore ? rows[^1].ImportArn : null;

        return new ListImportsResponse
        {
            ImportSummaryList = summaries,
            NextToken = nextToken,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private static ImportTableDescription ToImportDescription(ImportRow row)
    {
        var tableCreation = DeserializeTableCreationParameters(row.TableCreationJson);
        return new ImportTableDescription
        {
            ImportArn = row.ImportArn,
            ImportStatus = row.Status,
            TableArn = SqliteStore.TableArn(row.TableName),
            S3BucketSource = new S3BucketSource { S3Bucket = row.S3Bucket, S3KeyPrefix = row.S3KeyPrefix },
            InputFormat = row.InputFormat,
            InputCompressionType = row.InputCompression,
            TableCreationParameters = tableCreation,
            ImportedItemCount = row.ImportedCount ?? 0,
            ProcessedItemCount = row.ProcessedCount ?? 0,
            ProcessedSizeBytes = row.ProcessedBytes ?? 0,
            ErrorCount = row.ErrorCount ?? 0,
            StartTime = DateTime.Parse(row.StartTime, CultureInfo.InvariantCulture),
            EndTime = row.EndTime is not null ? DateTime.Parse(row.EndTime, CultureInfo.InvariantCulture) : null,
            FailureCode = row.FailureCode,
            FailureMessage = row.FailureMessage,
            ClientToken = row.ClientToken
        };
    }

    private static TableCreationParameters DeserializeTableCreationParameters(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        using var ksArr = root.GetProperty("KeySchema").EnumerateArray();
        List<KeySchemaElement> keySchema =
        [
            .. ksArr.Select(k => new KeySchemaElement
            {
                AttributeName = k.GetProperty("AttributeName").GetString()!,
                KeyType = k.GetProperty("KeyType").GetString()!
            })
        ];

        using var adArr = root.GetProperty("AttributeDefinitions").EnumerateArray();
        List<AttributeDefinition> attrDefs =
        [
            .. adArr.Select(a => new AttributeDefinition
            {
                AttributeName = a.GetProperty("AttributeName").GetString()!,
                AttributeType = a.GetProperty("AttributeType").GetString()!
            })
        ];

        var throughput = root.TryGetProperty("ProvisionedThroughput", out var pt) && pt.ValueKind != JsonValueKind.Null
            ? DeserializeProvisionedThroughput(pt)
            : null;

        var gsis = root.TryGetProperty("GlobalSecondaryIndexes", out var gsiArray) && gsiArray.ValueKind == JsonValueKind.Array
            ? DeserializeGlobalSecondaryIndexes(gsiArray)
            : null;

        return new TableCreationParameters
        {
            TableName = root.GetProperty("TableName").GetString()!,
            KeySchema = keySchema,
            AttributeDefinitions = attrDefs,
            ProvisionedThroughput = throughput,
            GlobalSecondaryIndexes = gsis
        };
    }

    private static Amazon.DynamoDBv2.Model.ProvisionedThroughput DeserializeProvisionedThroughput(JsonElement element) =>
        new()
        {
            ReadCapacityUnits = element.GetProperty("ReadCapacityUnits").GetInt64(),
            WriteCapacityUnits = element.GetProperty("WriteCapacityUnits").GetInt64()
        };

    private static List<GlobalSecondaryIndex> DeserializeGlobalSecondaryIndexes(JsonElement array)
    {
        using var arr = array.EnumerateArray();
        return
        [
            .. arr.Select(g =>
            {
                using var ks = g.GetProperty("KeySchema").EnumerateArray();
                return new GlobalSecondaryIndex
                {
                    IndexName = g.GetProperty("IndexName").GetString()!,
                    KeySchema =
                    [
                        .. ks.Select(gk => new KeySchemaElement
                        {
                            AttributeName = gk.GetProperty("AttributeName").GetString()!,
                            KeyType = gk.GetProperty("KeyType").GetString()!
                        })
                    ],
                    Projection = DeserializeProjection(g)
                };
            })
        ];
    }

    private static Amazon.DynamoDBv2.Model.Projection DeserializeProjection(JsonElement gsiElement)
    {
        if (!gsiElement.TryGetProperty("Projection", out var proj) || proj.ValueKind == JsonValueKind.Null)
            return new Amazon.DynamoDBv2.Model.Projection { ProjectionType = ProjectionType.ALL };

        var projection = new Amazon.DynamoDBv2.Model.Projection();
        if (proj.TryGetProperty("ProjectionType", out var projType) && projType.ValueKind != JsonValueKind.Null)
            projection.ProjectionType = projType.GetString()!;
        if (proj.TryGetProperty("NonKeyAttributes", out var nka) && nka.ValueKind == JsonValueKind.Array)
        {
            using var nkaArr = nka.EnumerateArray();
            projection.NonKeyAttributes = [.. nkaArr.Select(a => a.GetString()!)];
        }

        return projection;
    }
}
