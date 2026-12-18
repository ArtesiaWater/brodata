import logging
import os

import matplotlib.pyplot as plt
import pandas as pd

import brodata


def test_geotechnical_borehole_research():
    fname = os.path.join("tests", "data", "BHR000000353924.xml")
    bhrgt = brodata.bhr.GeotechnicalBoreholeResearch(fname)
    brodata.plot.bro_lithology(bhrgt.descriptiveBoreholeLog[0]["layer"])
    brodata.bhr.bhrgt_graph(fname)


def test_geotechnical_borehole_research_with_investigated_interval():
    bhr = brodata.bhr.GeotechnicalBoreholeResearch.from_bro_id("BHR000000365423")
    assert isinstance(bhr.boredInterval, pd.DataFrame)
    assert isinstance(bhr.investigatedInterval, pd.DataFrame)
    assert isinstance(bhr.waterContentDetermination, pd.DataFrame)
    assert isinstance(bhr.volumetricMassDensityDetermination, pd.DataFrame)
    assert isinstance(bhr.consistencyLimitsDetermination, pd.DataFrame)
    assert isinstance(bhr.plasticityAtSpecificWaterContent, pd.DataFrame)
    brodata.plot.descriptive_borehole_log(bhr)


def test_pedological_borehole_research():
    fname = os.path.join("tests", "data", "BHR000000175723.xml")
    brodata.bhr.PedologicalBoreholeResearch(fname)


def test_pedological_borehole_research_with_borehole_sample_analysis():
    fname = os.path.join("tests", "data", "BHR000000343841.xml")
    bhr = brodata.bhr.PedologicalBoreholeResearch(fname)
    assert isinstance(bhr.investigatedInterval, pd.DataFrame)
    assert isinstance(bhr.particleSizeDistributionDetermination, pd.DataFrame)
    assert len(bhr.particleSizeDistributionDetermination) == 21


def test_pedological_borehole_research_hydrophysics(caplog):
    fname = os.path.join("tests", "data", "BHR000000346012.xml")
    with caplog.at_level(logging.WARNING):
        bhr = brodata.bhr.PedologicalBoreholeResearch(fname)
    assert len(caplog.records) == 0

    ii = bhr.investigatedInterval
    assert isinstance(ii, pd.DataFrame)
    assert len(ii) == 6
    assert ii.loc[0, "horizonCode"] == "Ap"
    assert ii.loc[0, "characteristicModelled"] == "ja"
    assert ii.loc[2, "characteristicModelled"] == "nee"

    dbd = bhr.dryBulkDensityDetermination
    assert isinstance(dbd, pd.DataFrame)
    assert len(dbd) == 4
    assert dbd.loc[0, "investigatedInterval"] == 0
    assert dbd.loc[0, "dryBulkDensity"] == 1.287

    hc = bhr.hydraulicConductivityDetermination
    assert isinstance(hc, pd.DataFrame)
    assert len(hc) == 2
    assert hc.loc[0, "determinationId"] == "WDH01"
    assert hc.loc[0, "saturatedHydraulicConductivity"] == 1550.0

    wrs = bhr.waterretentionDeterminationStepwise
    assert isinstance(wrs, pd.DataFrame)
    assert len(wrs) == 10
    for col in [
        "investigatedInterval",
        "beginDepth",
        "endDepth",
        "determinationId",
        "soilWaterPotential",
        "volumetricWaterContent",
        "massWaterContent",
    ]:
        assert col in wrs.columns
    assert wrs.loc[0, "determinationId"] == "WRS03"
    assert wrs.loc[0, "soilWaterPotential"] == -10.0
    assert wrs.loc[0, "volumetricWaterContent"] == 0.439

    wcc = bhr.waterContentAndConductivityUnderDecreasingSoilWaterPotentialDetermination
    assert isinstance(wcc, pd.DataFrame)
    assert len(wcc) == 2
    assert wcc.loc[0, "tensiometerNumber"] == 4
    assert wcc.loc[1, "tensiometerNumber"] == 3

    evap = bhr.waterretentionEvaporation
    assert isinstance(evap, pd.DataFrame)
    assert evap.shape == (61, 10)
    assert set(evap["determinationId"]) == {"WGD01", "WGD02"}

    cond = bhr.waterContentAndConductivityUnderDecreasingSoilWaterPotential
    assert isinstance(cond, pd.DataFrame)
    assert cond.shape == (146, 7)
    assert set(cond["determinationId"]) == {"WGD01", "WGD02"}

    hcm = bhr.hydrophysicalCharacteristicsModelling
    assert isinstance(hcm, pd.DataFrame)
    assert len(hcm) == 2
    assert len(hcm.loc[0, "determinationId"]) == 13

    wrc = bhr.waterretentionCharacteristic
    assert isinstance(wrc, pd.DataFrame)
    assert len(wrc) == 2
    assert wrc.loc[0, "volumetricWaterContentAtSaturation"] == 0.42543
    assert wrc.loc[0, "shapefactorAlpha"] == 0.01199

    hcc = bhr.hydraulicConductivityCharacteristic
    assert isinstance(hcc, pd.DataFrame)
    assert len(hcc) == 2
    assert hcc.loc[0, "modelledSaturatedHydraulicConductivity"] == 7.201
    assert hcc.loc[0, "shapefactorLambda"] == 6.98344

    omc = bhr.organicMatterContentDetermination
    assert isinstance(omc, pd.DataFrame)
    assert len(omc) == 2
    assert omc.loc[0, "investigatedInterval"] == 2
    assert omc.loc[0, "organicMatterContent"] == 4.7
    assert omc.loc[0, "reportingLimit"] == 0.0

    psd = bhr.particleSizeDistributionDetermination
    assert isinstance(psd, pd.DataFrame)
    assert len(psd) == 18
    assert psd.loc[0, "investigatedInterval"] == 3
    assert psd.loc[0, "proportion"] == 26.5

    # Ensure no DataFrame attribute contains nested DataFrames or dicts
    for val in bhr.to_dict().values():
        if isinstance(val, pd.DataFrame):
            for col in val.columns:
                assert not val[col].apply(
                    lambda x: isinstance(x, (pd.DataFrame, dict))
                ).any()


def test_geological_borehole_research():
    bhr = brodata.bhr.GeologicalBoreholeResearch.from_bro_id("BHR000000429481")
    df = bhr.descriptiveBoreholeLog[0]["layer"]
    _, ax = plt.subplots(figsize=(10, 6))
    brodata.plot.bro_lithology_advanced(
        df, soil_name_column="soilNameNEN5104", z=bhr.offset, ax=ax
    )
    ax.set_ylim(
        [bhr.offset - df["lowerBoundary"].max(), bhr.offset - df["upperBoundary"].min()]
    )


def test_get_bhr_in_extent():
    extent = [119000, 120000, 440500, 441000]
    gdf = brodata.bhr.get_data_in_extent(extent=extent)
    line = [(extent[0], extent[2]), (extent[1], extent[3])]
    colors = brodata.plot.lithology_colors.copy()
    colors["kleiigeHumus"] = colors["klei"]
    brodata.plot.lithology_along_line(gdf, line, "bro", colors=colors)


def test_get_bhrp_characteristics_with_criteria():
    gdf = brodata.bhr.get_characteristics(
        brodata.bhr.PedologicalBoreholeResearch,
        x=171402,
        y=504777,
        radius=500,
        analysisType="hydrofysicaUitgebreid",
        characteristicModelled="JA",
    )
    assert "BHR000000346012" in gdf.index
