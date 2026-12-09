# Classify definite REST transaction rejections as `table.ErrCommitRejected`

In iceberg-go v0.8.0, REST `Catalog.CommitTable` wraps `table.ErrCommitRejected`
for HTTP 400, 401, 403 and 404. The corresponding `Catalog.CommitTransaction`
status map omits those wrappers. `MultiTableTransaction.Commit` forwards
the same error from the catalog. A caller that checks only the public commit
sentinels has to reconcile a definitely rejected multi-table request.

I reproduced it with two valid staged table changes against Lakekeeper v0.15.1.
A loopback proxy returned an Iceberg HTTP 400 response before forwarding the
POST. The single-table method returned an error matching both
`rest.ErrBadRequest` and `table.ErrCommitRejected`. The multi-table method
matched only `rest.ErrBadRequest`. An independent reader confirmed that the
proxy left both table heads unchanged.

Reuse the four single-table status mappings in the `CommitTransaction` override
map. Preserve the accompanying REST or catalog sentinel, the existing 409
conflict and 5xx mappings, and transport error behavior. A mock HTTP regression
test can cover the four rejection statuses with both decoded and malformed
error bodies. [v0.8.0 REST implementation](https://github.com/apache/iceberg-go/blob/v0.8.0/catalog/rest/rest.go#L1865-L1998)

I searched open and closed issues and PRs in `apache/iceberg-go` for
`"ErrCommitRejected" "CommitTransaction"` and `"commit transaction" "rejected"`,
and in `lakekeeper/lakekeeper` for `"transactions/commit" "rejected"`.
The original change explicitly left the multi-table paths out of scope.
The keyed replay PR concerns retrying idempotent requests. The current
`main` status map still has the same gap. [Issue #2341](https://github.com/apache/iceberg-go/issues/2341), [PR #2350](https://github.com/apache/iceberg-go/pull/2350), [PR #2679](https://github.com/apache/iceberg-go/pull/2679), [Current REST implementation](https://github.com/apache/iceberg-go/blob/main/catalog/rest/rest.go)
