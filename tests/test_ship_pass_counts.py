"""What the pages call the number of ships in a satellite pass."""
from services.api_gateway.routes import ships


def test_fixed_objects_are_not_counted_as_ships() -> None:
    """26 Dec 2026: the pages say a jetty or an islet is not counted as a ship, while the counts written with a pass still held it."""
    for passes in (ships._NEWEST_PASS, ships._LAST_PASSES):
        sql = ships._passes_sql(passes)
        assert "{" not in sql
        assert "COUNT(*) FILTER (WHERE c.fixed IS NOT TRUE) AS ships" in sql
        assert f"c.fixed IS NOT TRUE AND NOT s.fast_craft AND s.length_m >= {ships.COUNTED_LENGTH_M}" in sql
