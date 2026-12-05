using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;

namespace DynamoDbLite.Paginators;

internal sealed class ListBulkOperationsPaginator(IPaginator<ListBulkOperationsResponse> source)
    : IListBulkOperationsPaginator
{
    public IPaginatedEnumerable<ListBulkOperationsResponse> Responses { get; } = new PaginatedResponse<ListBulkOperationsResponse>(source);

    public IPaginatedEnumerable<BulkOperationSummary> BulkOperationsSummaryList { get; } =
        new PaginatedResultKeyResponse<ListBulkOperationsResponse, BulkOperationSummary>(source, static response => response.BulkOperationsSummaryList ?? []);
}
