import logging
import os

import geopandas as gpd
import pandas as pd

import brodata


def test_site_assessment_data(caplog):
    fname = os.path.join("tests", "data", "SAD000000011742.xml")
    with caplog.at_level(logging.WARNING):
        sad = brodata.sad.SiteAssessmentData(fname)
    assert len(caplog.records) == 0

    assert isinstance(sad.measurementPoint, gpd.GeoDataFrame)
    assert len(sad.measurementPoint) == 16

    assert isinstance(sad.boreholeSampleDescription, pd.DataFrame)
    assert len(sad.boreholeSampleDescription) == 54
    assert "measurementPoint" in sad.boreholeSampleDescription.columns

    assert isinstance(sad.soilSampling, pd.DataFrame)
    assert len(sad.soilSampling) == 60
    assert "id" in sad.soilSampling.columns

    assert isinstance(sad.soilSampleAnalysis, pd.DataFrame)
    assert len(sad.soilSampleAnalysis) == 217
    assert sad.soilSampleAnalysis.loc[0, "uom"] == "mg/kg"

    assert isinstance(sad.filter, pd.DataFrame)
    assert len(sad.filter) == 1
    assert sad.filter.loc[0, "measurementPoint"] == "1786310"

    assert isinstance(sad.groundwaterSampling, pd.DataFrame)
    assert len(sad.groundwaterSampling) == 1

    assert isinstance(sad.groundwaterSampleAnalysis, pd.DataFrame)
    assert len(sad.groundwaterSampleAnalysis) == 44
    assert sad.groundwaterSampleAnalysis.loc[0, "uom"] == "ug/l"

    assert isinstance(sad.mixedSampleAnalysis, pd.DataFrame)
    assert len(sad.mixedSampleAnalysis) == 293
    assert sad.mixedSampleAnalysis.loc[0, "mixedSampleAnalysis_name"] == "M01"
    assert set(sad.mixedSampleAnalysis.loc[0, "soilSampling"]).issubset(
        set(sad.soilSampling["id"])
    )

    # Ensure no DataFrame attribute contains nested DataFrames or dicts
    for val in sad.to_dict().values():
        if isinstance(val, pd.DataFrame):
            for col in val.columns:
                assert not val[col].apply(
                    lambda x: isinstance(x, (pd.DataFrame, dict))
                ).any()
