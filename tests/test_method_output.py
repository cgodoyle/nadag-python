import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point

from nadag_python.data_models import FIELD, MethodDataFrame, NadagData


@pytest.mark.parametrize(
    ("raw_quality", "expected_quality"),
    [
        ("1", 1),
        ("2", 2),
        (1, 1),
        (2.0, 2),
        (None, None),
        (float("nan"), None),
        ("", None),
        ("unknown", None),
        ("3", None),
    ],
)
def test_query_method_normalizes_only_known_rock_quality_codes_and_preserves_raw_data(
    raw_quality, expected_quality
):
    nadag_data = NadagData(
        bounds=(0, 0, 1, 1),
        locations=gpd.GeoDataFrame(
            {
                FIELD.id_field: ["location-1"],
                MethodDataFrame.geometry.value: [Point(0, 0)],
            },
            geometry=MethodDataFrame.geometry.value,
        ),
        investigations=gpd.GeoDataFrame(
            {
                FIELD.id_field: ["gbhu-1"],
                MethodDataFrame.location_id.value: ["location-1"],
                MethodDataFrame.depth_to_rock_quality.value: [raw_quality],
                MethodDataFrame.method_type_nadag.value: ["test-method"],
            }
        ),
        methods_info=pd.DataFrame(
            {
                MethodDataFrame.method_id.name: ["method-1"],
                FIELD.model_gbhu_id: ["gbhu-1"],
            }
        ),
    )

    method = nadag_data.query_method("method-1")

    assert method[MethodDataFrame.depth_to_rock_quality.name] == expected_quality
    if expected_quality is not None:
        assert type(method[MethodDataFrame.depth_to_rock_quality.name]) is int
    raw_value_after_query = nadag_data.investigations[MethodDataFrame.depth_to_rock_quality.value].iloc[0]
    if pd.isna(raw_quality):
        assert pd.isna(raw_value_after_query)
    else:
        assert raw_value_after_query == raw_quality
