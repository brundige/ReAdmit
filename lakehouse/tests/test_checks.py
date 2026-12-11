from lakehouse.quality import checks as c


def test_checks_find_violations(spark):
    df = spark.createDataFrame(
        [(1, "paid", 5), (1, "paid", -1), (2, None, 3)],
        "id long, status string, qty int",
    )
    assert c.unique("id").violations(df).count() == 1
    assert c.not_null("status").violations(df).count() == 1
    assert c.accepted_values("status", ["paid"]).violations(df).count() == 1
    assert c.expression("qty_positive", "qty > 0").violations(df).count() == 1
    assert c.min_rows(10).violations(df).count() == 1
    assert c.min_rows(3).violations(df).count() == 0


def test_relationship_finds_orphans(spark):
    child = spark.createDataFrame([(1,), (2,), (None,)], "customer_id long")
    parent = spark.createDataFrame([(1,)], "customer_id long")
    assert c.relationship("customer_id", parent, "customer_id").violations(child).count() == 1