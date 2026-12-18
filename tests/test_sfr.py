import logging
import os

import pandas as pd

import brodata


def test_soil_face_research(caplog):
    fname = os.path.join("tests", "data", "SFR000000000243.xml")
    with caplog.at_level(logging.WARNING):
        sfr = brodata.sfr.SoilFaceResearch(fname)
    assert len(caplog.records) == 0
    assert isinstance(sfr.soilLayer, pd.DataFrame)
    assert len(sfr.soilLayer) == 5


def test_soil_face_research_with_non_standardised_fraction(caplog):
    with caplog.at_level(logging.WARNING):
        sfr = brodata.sfr.SoilFaceResearch.from_bro_id("SFR000000001861")
    assert len(caplog.records) == 0

    assert isinstance(sfr.investigatedInterval, pd.DataFrame)
    assert len(sfr.investigatedInterval) == 4

    assert isinstance(sfr.particleSizeDistributionDetermination, pd.DataFrame)
    assert len(sfr.particleSizeDistributionDetermination) == 28
    assert sfr.particleSizeDistributionDetermination.loc[0, "upperBoundary"] == 2
    assert sfr.particleSizeDistributionDetermination.loc[0, "proportion"] == 15.4

    # Ensure no DataFrame attribute contains nested DataFrames or dicts
    for val in sfr.to_dict().values():
        if isinstance(val, pd.DataFrame):
            for col in val.columns:
                assert not val[col].apply(
                    lambda x: isinstance(x, (pd.DataFrame, dict))
                ).any()
