# Return HTTP 204 for a successful Iceberg multi-table commit

Lakekeeper v0.15.1 returned HTTP 200 on successful
`POST /v1/{prefix}/transactions/commit` requests. A loopback proxy recorded the
upstream status before forwarding the response, and an independent Iceberg
reader confirmed that both tables advanced. The Iceberg REST specification
lists HTTP 204 with no content for this operation. iceberg-go v0.8.0 accepted
the 200, so there was no publish failure in this test. A client that requires
the specified success status could report an error after the commit is visible.
[Iceberg REST OpenAPI](https://apache.googlesource.com/iceberg/+/refs/heads/main/open-api/rest-catalog-open-api.yaml#1604)

The route still forwards `Result<()>` directly on `main`. Map successful
results to an explicit `StatusCode::NO_CONTENT` and add a route test for the
status and empty body, preserving the existing error responses.
[v0.15.1 route](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/api/iceberg/v1/tables.rs#L582-L594),
[current route](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/api/iceberg/v1/tables.rs#L582-L594)

I searched open and closed issues and PRs in `lakekeeper/lakekeeper` for
`"transactions/commit" "204"` and `"commit_transaction" "StatusCode::OK"`.
The closed hits concern GCS support and task internals. I found no matching
status-code report.
