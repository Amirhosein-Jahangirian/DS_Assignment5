def test_silver_keeps_zeros_and_quarantines(spark, lake):
    good = spark.read.parquet(str(lake / "runs/r1/silver"))
    bad = spark.read.parquet(str(lake / "runs/r1/quarantine"))
    assert (good.count(), bad.count()) == (7, 2)
    assert {r.from_bank for r in good.collect()} == {"010", "020", "030"}
    assert any("bad_timestamp" in r.reasons for r in bad.collect())
