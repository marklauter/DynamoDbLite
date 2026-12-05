namespace DynamoDbLite.SqliteStores.Models;

internal sealed record TableKeysRow(
    string TableName,
    string KeySchemaJson,
    string AttributeDefinitionsJson,
    string GlobalSecondaryIndexesJson,
    string LocalSecondaryIndexesJson);
