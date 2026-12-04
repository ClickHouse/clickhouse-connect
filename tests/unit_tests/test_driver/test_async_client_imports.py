from clickhouse_connect.driver import insert, query, summary


def test_async_client_data_model_imports():
    from clickhouse_connect.driver.asyncclient import InsertContext, QueryContext, QueryResult, QuerySummary

    assert InsertContext is insert.InsertContext
    assert QueryContext is query.QueryContext
    assert QueryResult is query.QueryResult
    assert QuerySummary is summary.QuerySummary
