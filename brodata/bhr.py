# ruff: noqa: F401
import logging
import tempfile

import pandas as pd

from . import bro

logger = logging.getLogger(__name__)


class _BoreholeResearch(bro.FileOrUrl):
    """Class to represent a Borehole Research (BHR) from the BRO.

    BHR-GT: https://www.bro-productomgeving.nl/__attachments/1607501782/DO_ResponseBHR_GT_O_DP.xml?inst-v=b22a9e44-fb13-4fb2-8480-df44d20adeb7
    link found at https://www.bro-productomgeving.nl/bpo/latest/bhr-gt-voorbeeldberichten-uitgifte)
    """

    def _read_contents(self, tree):
        ns = {
            "brocom": "http://www.broservices.nl/xsd/brocommon/3.0",
            "gml": "http://www.opengis.net/gml/3.2",
            "bhrgtcom": "http://www.broservices.nl/xsd/bhrgtcommon/2.1",
            "xmlns": self._xmlns,
        }
        bhr = self._get_main_object(tree, self._object_name, ns)
        for key in bhr.attrib:
            setattr(self, key.split("}", 1)[1], bhr.attrib[key])
        for child in bhr:
            key = self._get_tag(child)
            if len(child) == 0:
                setattr(self, key, child.text)
            elif key == "standardizedLocation":
                self._read_standardized_location(child)
            elif key == "deliveredLocation":
                self._read_delivered_location(child)
            elif key in ["researchReportDate"]:
                setattr(self, key, self._read_date(child))
            elif key in ["siteCharacteristic"]:
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in [
                        "landUse",
                        "drained",
                        "soilUse",
                        "positionOnGroundBody",
                        "temporaryChange",
                    ]:
                        setattr(self, key, grandchild.text)
                    elif key in [
                        "meanHighestGroundwaterTable",
                        "meanLowestGroundwaterTable",
                    ]:
                        setattr(self, key, float(grandchild.text))
                    else:
                        self._warn_unknown_tag(key)
            elif key in ["registrationHistory", "reportHistory"]:
                self._read_children_of_children(child)
            elif key == "deliveredVerticalPosition":
                self._read_delivered_vertical_position(child)
            elif key == "boring":
                if self._check_single_child_with_tag(child, "Boring"):
                    child = child[0]
                self._read_boring(child)
            elif key == "boreholeSampleDescription":
                self._read_borehole_sample_description(child)
            elif key == "boreholeSampleAnalysis":
                # Check if there's an BoreholeSampleAnalysis wrapper element
                if self._check_single_child_with_tag(child, "BoreholeSampleAnalysis"):
                    child = child[0]
                self._read_borehole_sample_analysis(child)
            else:
                self._warn_unknown_tag(key)
        for key in [
            "completedInterval",
            "boredInterval",
            "sampledInterval",
            "investigatedInterval",
            "boringVelocity",
            "excavatedLayer",
            "particleSizeDistributionDetermination",
            "consistencyLimitsDetermination",
            "plasticityAtSpecificWaterContent",
            "dryBulkDensityDetermination",
            "hydraulicConductivityDetermination",
            "hydraulicConductivityChange",
            "waterretentionDeterminationStepwise",
            "waterContentAndConductivityUnderDecreasingSoilWaterPotentialDetermination",
            "waterretentionEvaporation",
            "waterContentAndConductivityUnderDecreasingSoilWaterPotential",
            "hydrophysicalCharacteristicsModelling",
            "waterretentionCharacteristic",
            "hydraulicConductivityCharacteristic",
            "organicMatterContentDetermination",
            "waterContentDetermination",
            "volumetricMassDensityDetermination",
            "volumetricMassDensitySolidsDetermination",
        ]:
            if hasattr(self, key):
                setattr(self, key, pd.DataFrame(getattr(self, key)))

    def _read_boring(self, node):
        for child in node:
            key = self._get_tag(child)
            if key in ["boringStartDate", "boringEndDate"]:
                setattr(self, key, self._read_date(child))
            elif key in [
                "preparation",
                "trajectoryExcavated",
                "rockReached",
                "boringProcedure",
                "casingUsed",
                "flushingMedium",
                "stopCriterion",
                "trajectoryRemoved",
                "samplingProcedure",
                "subsurfaceContaminated",
                "boreholeCompleted",
            ]:
                setattr(self, key, child.text)
            elif key in [
                "finalDepthBoring",
                "groundwaterLevel",
                "finalDepthSampling",
                "finalDepthExcavation",
                "finalDepthTemporaryCasing",
            ]:
                setattr(self, key, self._parse_float(child))
            elif key in [
                "temporaryCasingUsed",
                "flushingMediumUsed",
                "flushingAdditive",
            ]:
                setattr(self, key, child.text)
            elif key == "boredTrajectory":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["beginDepth", "endDepth"]:
                        setattr(self, key, self._parse_float(grandchild))
            elif key in ["boredInterval", "sampledInterval", "completedInterval"]:
                self._read_interval(child, key)
            elif key == "boringTool":
                self._read_boring_tool(child)
            elif key == "boringVelocity":
                if not hasattr(self, key):
                    setattr(self, key, [])
                bv = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["elapsedTime", "depth"]:
                        bv[key2] = self._parse_float(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
                self.boringVelocity.append(bv)
            elif key == "excavatedLayer":
                if not hasattr(self, key):
                    setattr(self, key, [])
                el = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["upperBoundary", "lowerBoundary"]:
                        el[key2] = self._parse_float(grandchild)
                    elif key2 in ["excavatedMaterial"]:
                        el[key2] = grandchild.text
                    else:
                        self._warn_unknown_tag(key2)
                self.excavatedLayer.append(el)
            else:
                self._warn_unknown_tag(key)

    def _read_borehole_sample_analysis(self, node):
        for child in node:
            key = self._get_tag(child)
            if key == "analysisReportDate":
                setattr(self, key, self._read_date(child))
            elif key in ["analysisType", "locationSpecific", "analysisProcedure"]:
                setattr(self, key, child.text)
            elif key == "investigatedInterval":
                if not hasattr(self, key):
                    setattr(self, key, [])
                # Check if there's an InvestigatedInterval wrapper element
                if self._check_single_child_with_tag(child, "InvestigatedInterval"):
                    child = child[0]
                interval_idx = len(self.investigatedInterval)
                ii = self._read_investigated_interval(child, interval_idx)
                self.investigatedInterval.append(ii)
            else:
                self._warn_unknown_tag(key)

    @staticmethod
    def _set_or_append(d, key, value):
        if key in d:
            if not isinstance(d[key], list):
                d[key] = [d[key]]
            d[key].append(value)
        else:
            d[key] = value

    def _append_analysis_rows(self, key, rows):
        if not rows:
            return
        if not hasattr(self, key):
            setattr(self, key, [])
        getattr(self, key).extend(rows)

    @staticmethod
    def _expand_rows(base, series):
        if isinstance(series, pd.DataFrame) and not series.empty:
            return [base | row for row in series.to_dict(orient="records")]
        if isinstance(series, list) and len(series) > 0:
            return [base | row for row in series]
        return [base]

    def _read_investigated_interval(self, node, interval_idx):
        d = {}
        determinations = []
        for child in node:
            key = self._get_tag(child)
            if key in ["beginDepth", "endDepth"]:
                d[key] = self._parse_float(child)
            elif key in [
                "locationSpecific",
                "characteristicModelled",
                "sampleQuality",
                "analysisType",
                "waterContentDetermined",
                "organicMatterContentDetermined",
                "carbonateContentDetermined",
                "volumetricMassDensityDetermined",
                "volumetricMassDensitySolidsDetermined",
                "described",
            ]:
                d[key] = child.text
            elif key == "horizonCode":
                self._set_or_append(d, key, child.text)
            elif key in [
                "particleSizeDistributionDetermination",
                "consistencyLimitsDetermination",
                "dryBulkDensityDetermination",
                "hydraulicConductivityDetermination",
                "waterretentionDeterminationStepwise",
                "waterContentAndConductivityUnderDecreasingSoilWaterPotentialDetermination",
                "hydrophysicalCharacteristicsModelling",
                "organicMatterContentDetermination",
                "waterContentDetermination",
                "volumetricMassDensityDetermination",
                "volumetricMassDensitySolidsDetermination",
            ]:
                determinations.append((key, child))
            else:
                self._warn_unknown_tag(key)

        interval_ref = {
            "investigatedInterval": interval_idx,
            "beginDepth": d.get("beginDepth"),
            "endDepth": d.get("endDepth"),
        }

        for key, child in determinations:
            if key == "particleSizeDistributionDetermination":
                if self._check_single_child_with_tag(
                    child, "ParticleSizeDistributionDetermination"
                ):
                    nodes = [child[0]]
                else:
                    nodes = [child]
                for subnode in nodes:
                    psdd = self._read_particle_size_distribution_determination(subnode)
                    fractions = psdd.pop("nonStandardisedFraction", None)
                    self._append_analysis_rows(
                        key, self._expand_rows(interval_ref | psdd, fractions)
                    )
            elif key == "consistencyLimitsDetermination":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "ConsistencyLimitsDetermination":
                        cld = self._read_consistency_limits_determination(grandchild)
                        plasticity = cld.pop("plasticityAtSpecificWaterContent", None)
                        self._append_analysis_rows(key, [interval_ref | cld])
                        if plasticity:
                            self._append_analysis_rows(
                                "plasticityAtSpecificWaterContent",
                                [interval_ref | row for row in plasticity],
                            )
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "dryBulkDensityDetermination":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "DryBulkDensityDetermination":
                        dbd = self._read_dry_bulk_density_determination(grandchild)
                        self._append_analysis_rows(key, [interval_ref | dbd])
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "hydraulicConductivityDetermination":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "HydraulicConductivityDetermination":
                        hc = self._read_hydraulic_conductivity_determination(grandchild)
                        hc_change = hc.pop("hydraulicConductivityChange", None)
                        self._append_analysis_rows(key, [interval_ref | hc])
                        if isinstance(hc_change, pd.DataFrame) and not hc_change.empty:
                            ref = interval_ref | {
                                "determinationId": hc.get("determinationId")
                            }
                            self._append_analysis_rows(
                                "hydraulicConductivityChange",
                                self._expand_rows(ref, hc_change),
                            )
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "waterretentionDeterminationStepwise":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "WaterretentionDeterminationStepwise":
                        wrs = self._read_waterretention_determination_stepwise(
                            grandchild
                        )
                        wr = wrs.pop("waterretention", None)
                        self._append_analysis_rows(
                            key, self._expand_rows(interval_ref | wrs, wr)
                        )
                    else:
                        self._warn_unknown_tag(key2)
            elif (
                key
                == "waterContentAndConductivityUnderDecreasingSoilWaterPotentialDetermination"
            ):
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if (
                        key2
                        == "WaterContentAndConductivityUnderDecreasingSoilWaterPotentialDetermination"
                    ):
                        wcc = self._read_water_content_and_conductivity_determination(
                            grandchild
                        )
                        evap = wcc.pop("waterretentionEvaporation", None)
                        cond = wcc.pop(
                            "waterContentAndConductivityUnderDecreasingSoilWaterPotential",
                            None,
                        )
                        self._append_analysis_rows(key, [interval_ref | wcc])
                        ref = interval_ref | {
                            "determinationId": wcc.get("determinationId")
                        }
                        if isinstance(evap, pd.DataFrame) and not evap.empty:
                            self._append_analysis_rows(
                                "waterretentionEvaporation",
                                self._expand_rows(ref, evap),
                            )
                        if isinstance(cond, pd.DataFrame) and not cond.empty:
                            self._append_analysis_rows(
                                "waterContentAndConductivityUnderDecreasingSoilWaterPotential",
                                self._expand_rows(ref, cond),
                            )
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "hydrophysicalCharacteristicsModelling":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "HydrophysicalCharacteristicsModelling":
                        hcm = self._read_hydrophysical_characteristics_modelling(
                            grandchild
                        )
                        wrc = hcm.pop("waterretentionCharacteristic", None)
                        hcc = hcm.pop("hydraulicConductivityCharacteristic", None)
                        self._append_analysis_rows(key, [interval_ref | hcm])
                        mod_ref = interval_ref | {
                            "modellingProcedure": hcm.get("modellingProcedure"),
                            "modellingMethod": hcm.get("modellingMethod"),
                        }
                        if wrc is not None:
                            rc = wrc.pop("retentionCurve", None)
                            self._append_analysis_rows(
                                "waterretentionCharacteristic",
                                self._expand_rows(mod_ref | wrc, rc),
                            )
                        if hcc is not None:
                            hc_curve = hcc.pop("hydraulicConductivityCurve", None)
                            self._append_analysis_rows(
                                "hydraulicConductivityCharacteristic",
                                self._expand_rows(mod_ref | hcc, hc_curve),
                            )
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "organicMatterContentDetermination":
                if self._check_single_child_with_tag(
                    child, "OrganicMatterContentDetermination"
                ):
                    child = child[0]
                omc = self._read_organic_matter_content_determination(child)
                self._append_analysis_rows(key, [interval_ref | omc])
            elif key == "waterContentDetermination":
                wcd = self._read_water_content_determination(child)
                self._append_analysis_rows(key, [interval_ref | wcd])
            elif key == "volumetricMassDensityDetermination":
                vmd = self._read_volumetric_mass_density_determination(child)
                self._append_analysis_rows(key, [interval_ref | vmd])
            elif key == "volumetricMassDensitySolidsDetermination":
                vmds = self._read_volumetric_mass_density_solids_determination(child)
                self._append_analysis_rows(key, [interval_ref | vmds])

        return d

    def _read_dry_bulk_density_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "dryingTemperature",
                "volumeWaterSaturated",
            ]:
                d[key] = child.text
            elif key in ["ringDiameter", "ringHeight", "dryBulkDensity"]:
                d[key] = self._parse_float(child)
            elif key == "materialIrregularity":
                self._set_or_append(d, key, child.text)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_hydraulic_conductivity_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationId",
                "determinationProcedure",
                "determinationMethod",
                "verticallySampled",
                "flowDownwards",
                "usedMedium",
                "waterDegassed",
                "performanceIrregularity",
            ]:
                d[key] = child.text
            elif key in [
                "ringDiameter",
                "ringHeight",
                "temperature",
                "saturatedHydraulicConductivity",
            ]:
                d[key] = self._parse_float(child)
            elif key == "materialIrregularity":
                self._set_or_append(d, key, child.text)
            elif key == "hydraulicConductivityChange":
                d[key] = self._read_data_array(child)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_waterretention_determination_stepwise(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationId",
                "determinationProcedure",
                "determinationMethod",
                "ringSampleUsed",
                "adsorptive",
                "dryingTemperature",
                "dryingPeriod",
                "determinationMethodVolumetricWaterContent",
                "saltCorrectionMethod",
            ]:
                d[key] = child.text
            elif key in [
                "ringDiameter",
                "ringHeight",
                "temperature",
                "relativeHumidity",
                "dryBulkDensity",
            ]:
                d[key] = self._parse_float(child)
            elif key == "materialIrregularity":
                self._set_or_append(d, key, child.text)
            elif key == "waterretention":
                d[key] = self._read_data_array(
                    child,
                    columns=[
                        "soilWaterPotential",
                        "volumetricWaterContent",
                        "massWaterContent",
                    ],
                )
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_water_content_and_conductivity_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationId",
                "determinationProcedure",
                "determinationMethod",
                "verticallySampled",
                "filmUsed",
            ]:
                d[key] = child.text
            elif key in [
                "ringDiameter",
                "ringHeight",
                "temperature",
                "relativeHumidity",
                "dryBulkDensity",
            ]:
                d[key] = self._parse_float(child)
            elif key == "materialIrregularity":
                self._set_or_append(d, key, child.text)
            elif key == "overviewTensiometerCharacteristics":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    col = f"tensiometer{key2[0].upper()}{key2[1:]}"
                    if key2 == "number":
                        d[col] = int(grandchild.text)
                    elif key2 in [
                        "length",
                        "diameter",
                        "depth1",
                        "depth2",
                        "depth3",
                        "depth4",
                    ]:
                        d[col] = self._parse_float(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "waterretentionEvaporation":
                d[key] = self._read_data_array(
                    child,
                    columns=[
                        "elapsedTime",
                        "soilWaterPotentialDepth1",
                        "soilWaterPotentialDepth2",
                        "soilWaterPotentialDepth3",
                        "soilWaterPotentialDepth4",
                        "volumetricWaterContent",
                    ],
                )
            elif key == "waterContentAndConductivityUnderDecreasingSoilWaterPotential":
                d[key] = self._read_data_array(
                    child,
                    columns=[
                        "soilWaterPotential",
                        "volumetricWaterContent",
                        "hydraulicConductivity",
                    ],
                )
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_hydrophysical_characteristics_modelling(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key == "determinationId":
                if key not in d:
                    d[key] = []
                d[key].append(child.text)
            elif key in ["modellingProcedure", "modellingMethod"]:
                d[key] = child.text
            elif key == "waterretentionCharacteristic":
                wrc = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in [
                        "volumetricWaterContentAtSaturation",
                        "residualVolumetricWaterContent",
                    ]:
                        wrc[key2] = self._parse_float(grandchild)
                    elif key2 == "simpleCurve":
                        wrc[key2] = grandchild.text
                    elif key2 == "retentionCurve":
                        wrc[key2] = self._read_data_array(
                            grandchild,
                            columns=[
                                "shapefactorAlpha",
                                "shapefactorN",
                                "shapefactorM",
                                "weightfactor",
                            ],
                        )
                    else:
                        self._warn_unknown_tag(key2)
                d[key] = wrc
            elif key == "hydraulicConductivityCharacteristic":
                hcc = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "modelledSaturatedHydraulicConductivity":
                        hcc[key2] = self._parse_float(grandchild)
                    elif key2 == "simpleCurve":
                        hcc[key2] = grandchild.text
                    elif key2 == "hydraulicConductivityCurve":
                        hcc[key2] = self._read_data_array(
                            grandchild,
                            columns=[
                                "shapefactorAlpha",
                                "shapefactorN",
                                "shapefactorM",
                                "shapefactorLambda",
                                "weightfactor",
                            ],
                        )
                    else:
                        self._warn_unknown_tag(key2)
                d[key] = hcc
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_organic_matter_content_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "lutumCorrectionApplied",
                "freeIronCorrectionApplied",
            ]:
                d[key] = child.text
            elif key in ["reportingLimit", "organicMatterContent"]:
                d[key] = self._parse_float(child)
            elif key in ["removedMaterial", "performanceIrregularity"]:
                self._set_or_append(d, key, child.text)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_water_content_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "sampleMoistness",
                "removedMaterial",
            ]:
                d[key] = child.text
            elif key == "determinationResult":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["waterContent"]:
                        d[key2] = self._parse_float(grandchild)
                    elif key2 in [
                        "dryingTemperature",
                        "dryingPeriod",
                        "saltCorrectionMethod",
                    ]:
                        d[key2] = grandchild.text
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_volumetric_mass_density_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "sampleMoistness",
            ]:
                d[key] = child.text
            elif key in ["volumetricMassDensity"]:
                d[key] = self._parse_float(child)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_volumetric_mass_density_solids_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "usedMedium",
                "sampleContainerVolume",
                "removedMaterial",
            ]:
                d[key] = child.text
            elif key in ["volumetricMassDensitySolids"]:
                d[key] = self._parse_float(child)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_particle_size_distribution_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "particleSizeDistributionStandardised",
                "dispersionMethod",
            ]:
                d[key] = child.text
            elif key == "nonStandardisedFraction":
                if key not in d:
                    d[key] = []
                d2 = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["lowerBoundary", "upperBoundary"]:
                        d2[key2] = int(grandchild.text)
                    elif key2 in ["proportion"]:
                        d2[key2] = self._parse_float(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
                d[key].append(d2)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_consistency_limits_determination(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "determinationProcedure",
                "determinationMethod",
                "usedMedium",
                "conusType",
            ]:
                d[key] = child.text
            elif key in [
                "fractionLarger500um",
                "liquidLimit",
                "plasticLimit",
                "plasticityIndex",
            ]:
                d[key] = self._parse_float(child)
            elif key == "performanceIrregularity":
                if key not in d:
                    d[key] = []
                d[key].append(child.text)
            elif key == "plasticityAtSpecificWaterContent":
                if key not in d:
                    d[key] = []
                d2 = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["waterContent", "penetrationDepth"]:
                        d2[key2] = self._parse_float(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
                d[key].append(d2)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_interval(self, node, key):
        if not hasattr(self, key):
            setattr(self, key, [])
        d = {}
        to_float = ["beginDepth", "endDepth"]
        self._read_children_of_children(node, d, to_float=to_float)
        getattr(self, key).append(d)

    def _read_boring_tool(self, node):
        d = {}
        to_float = ["boringToolDiameter", "beginDepth", "endDepth"]
        self._read_children_of_children(node, d, to_float=to_float)
        self.boringTool = d

    def _read_borehole_sample_description(self, node):
        for child in node:
            key = self._get_tag(child)
            if key == "BoreholeSampleDescription":
                self._read_borehole_sample_description(child)
            elif key == "descriptiveBoreholeLog":
                if not hasattr(self, "descriptiveBoreholeLog"):
                    self.descriptiveBoreholeLog = []
                if self._check_single_child_with_tag(child, "DescriptiveBoreholeLog"):
                    child = child[0]
                dbl = self._read_descriptive_borehole_log(child)
                self.descriptiveBoreholeLog.append(dbl)
            elif key == "descriptionReportDate":
                setattr(self, key, self._read_date(child))
            elif key == "result":
                self._read_borehole_sample_description_result(child)
            elif key in ["phenomenonTime", "resultTime"]:
                setattr(self, key, self._read_time_instant(child))
            elif key in [
                "descriptionProcedure",
                "procedure",
                "observedProperty",
                "featureOfInterest",
                "descriptionMethod",
                "descriptionLocation",
                "fractionDistributionDetermined",
            ]:
                setattr(self, key, child.text)
            elif key in ["lowerBoundarySandFraction"]:
                setattr(self, key, int(child.text))
            elif key == "soilClassification":
                if hasattr(self, key):
                    self._raise_assumed_single(key)
                setattr(self, key, self._read_soil_classification(child))
            else:
                self._warn_unknown_tag(key)

    def _read_soil_classification(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "codeGroup",
                "classificationCode",
                "featureTop",
                "soilClass",
                "subsoilPeat",
                "lowerBoundaryPeat",
                "textureClass",
                "textureProfile",
                "subsoilDuinVagueSoil",
                "carbonateProfile",
                "peatClass",
                "reworkingClass",
                "groundwaterTableClass",
                "featureSite",
            ]:
                d[key] = child.text
            elif key == "featureBottom":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key == "feature":
                        d[key] = grandchild.text
                    elif key == "beginDepth":
                        d[key] = float(grandchild.text)
                    else:
                        self._warn_unknown_tag(key)
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_borehole_sample_description_result(self, node):
        boreholeSampleDescription = []
        for child in node:
            key = self._get_tag(child)
            if len(child) == 0:
                setattr(self, key, child.text)
            elif key == "soilLayer":
                d = {}
                to_float = [
                    "upperBoundary",
                    "lowerBoundary",
                    "organicMatterContent",
                    "clayContent",
                ]
                to_int = ["numberOfLayerComponents"]
                self._read_children_of_children(
                    child, d=d, to_float=to_float, to_int=to_int
                )
                boreholeSampleDescription.append(d)
            elif key == "litterLayer":
                if hasattr(self, key):
                    self._raise_assumed_single(key)
                setattr(self, key, {})
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in [
                        "upperBoundary",
                        "lowerBoundary",
                        "organicMatterContent",
                    ]:
                        self.litterLayer[key] = float(grandchild.text)
                    elif key in ["horizonCode", "litterType"]:
                        self.litterLayer[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)

            else:
                self._warn_unknown_tag(key)
        df = pd.DataFrame(boreholeSampleDescription)
        if hasattr(self, "boreholeSampleDescription"):
            self._raise_assumed_single("boreholeSampleDescription")
        setattr(self, "boreholeSampleDescription", df)


class GeotechnicalBoreholeResearch(_BoreholeResearch):
    """Class to represent a Geotechnical Borehole Research (BHR_GT) from the BRO."""

    _object_name = "BHR_GT_O"
    _xmlns = "http://www.broservices.nl/xsd/dsbhr-gt/2.1"
    _rest_url = "https://publiek.broservices.nl/sr/bhrgt/v2"
    _char = "BHR_GT_C"


def bhrgt_graph(
    xml_file,
    to_file=None,
    timeout=5,
    language="nl",
    asNAP=False,
    topMv=None,
    bottomMv=None,
    topNap=None,
    bottomNap=None,
    return_fname=False,
):
    """
    Generate a svg-graph of a bhrgt-file (GeotechnicalBoreholeResearch).

    Parameters
    ----------
    xml_file : str
        The filename of the xml-file to generate a graphical representation of.
    to_file : str, optional
        The filename to save the svg-file to. The default is None.
    timeout : int or float, optional
        A number indicating how many seconds to wait for the client to make a connection
        and/or send a response. The default is 5.
    language : str, optional
        DESCRIPTION. The default is "nl".
    asNAP : bool, optional
        If True, display the height of the drilling in m NAP. If False, display the
        height in meter below surface level. The default is False.
    topMv : float, optional
        Highest point in the graph, in m below surface level (mv). Needs to be specified
        together with bottomMv. The default is None.
    bottomMv : float, optional
        Lowest point in the graph, in m below surface level (mv). Needs to be specified
        together with topMv. The default is None.
    topNap : float, optional
        Highest point in the graph, in m NAP. Needs to be specified together with
        bottomNap. The default is None.
    bottomNap : float, optional
        Lowest point in the graph, in m NAP. Needs to be specified together with
        topNAP. The default is None.
    return_fname : bool, optional
        If True, Return the filename of the svg-file. The default is False.

    Returns
    -------
    IPython.display.SVG or str
        A graphical representation of the svg-file or the filename of the svg-file.

    """
    url = "https://publiek.broservices.nl/sr/bhrgt/v2/profile/graph/dispatch"
    params = {"language": language, "asNAP": asNAP}

    if ((topMv is None) + (bottomMv is None)) == 1:
        raise (ValueError("Both topMv and bottomMv need to be specified, or none"))
    if topMv is not None:
        params["topMv"] = topMv
        params["bottomMv"] = bottomMv

    if ((topNap is None) + (bottomNap is None)) == 1:
        raise (ValueError("Both topNap and bottomNap need to be specified, or none"))
    if topNap is not None:
        params["topNap"] = topNap
        params["bottomNap"] = bottomNap

    with open(xml_file, "rb") as data:
        r = bro.util.post_with_rate_limit(
            url, data=data, timeout=timeout, params=params
        )
    r.raise_for_status()
    if to_file is None:
        to_file = tempfile.NamedTemporaryFile(suffix=".svg").name
    with open(to_file, "w", encoding="utf-8") as f:
        f.write(r.text)
    if return_fname:
        return to_file
    else:
        from IPython.display import SVG

        return SVG(to_file)


class PedologicalBoreholeResearch(_BoreholeResearch):
    """Class to represent a Pedological Borehole Research (BHR_P) from the BRO."""

    _object_name = "BHR_O"
    _xmlns = "http://www.broservices.nl/xsd/dsbhr/2.0"
    _rest_url = "https://publiek.broservices.nl/sr/bhrp/v2"
    _char = "BHR_C"


class GeologicalBoreholeResearch(_BoreholeResearch):
    """Class to represent a Geological Borehole Research (BHR_G) from the BRO."""

    _object_name = "BHR_G_O"
    _xmlns = "http://www.broservices.nl/xsd/dsbhrg/3"
    _rest_url = "https://publiek.broservices.nl/sr/bhrg/v3"
    _char = "BHR_G_C"


def get_bro_ids_of_bronhouder(bronhouder, bhr_class=GeotechnicalBoreholeResearch):
    """
    Retrieve list of BRO (Basisregistratie Ondergrond) IDs for a given bronhouder.

    This function sends a GET request to the REST API to fetch the BRO IDs associated
    with the specified bronhouder. If the request is unsuccessful, it logs an error
    message.

    Parameters
    ----------
    bronhouder : str
        The identifier for the bronhouder to retrieve the associated BRO IDs.
    bhr_class : class
        The class of borehole objects. The default is GeotechnicalBoreholeResearch.
        Other options are PedologicalBoreholeResearch and GeologicalBoreholeResearch.

    Returns
    -------
    list or None
        A list of BRO IDs if the request is successful. Returns `None` if the request
        fails.
    """
    return bro._get_bro_ids_of_bronhouder(bhr_class, bronhouder)


def get_data_for_bro_ids(bhr_class=GeotechnicalBoreholeResearch, **kwargs):
    _check_first_argument(bhr_class)
    return bro._get_data_for_bro_ids(bhr_class, **kwargs)


def get_characteristics(bhr_class=GeotechnicalBoreholeResearch, **kwargs):
    """
    Get characteristics of a set of registered objects for a given object class.

    The maximum number of objects that can be retrieved is 2000 for a single request.

    Parameters
    ----------
    bhr_class : class
        The class of borehole objects. The default is GeotechnicalBoreholeResearch.
        Other options are PedologicalBoreholeResearch and GeologicalBoreholeResearch.
    tmin : str or pd.Timestamp, optional
        The minimum registrationPeriod of the requested characteristics. The default is
        None.
    tmax : str or pd.Timestamp, optional
        The maximum registrationPeriod of the requested characteristics. The default is
        None.
    extent : list or tuple of 4 floats, optional
        Download the characteristics within extent ([xmin, xmax, ymin, ymax]). The
        default is None.
    x : float, optional
        The x-coordinate of the center of the circle in which the characteristics are
        requested. The default is None.
    y : float, optional
        The y-coordinate of the center of the circle in which the characteristics are
        requested. The default is None.
    radius : float, optional
        The radius in meters of the center of the circle in which the characteristics
        are requested. The default is 1000.0.
    epsg : str, optional
        The coordinate reference system of the specified extent, x or y, and of the
        resulting GeoDataFrame. The default is 28992, which is the Dutch RD-system.
    to_file : str, optional
        When not None, save the characteristics to a file with a name as specified in
        to_file. The defaults None.
    use_all_corners_of_extent : bool, optional
        Because the extent by default is given in epsg 28992, some locations along the
        border of a requested extent will not be returned in the result. To solve this
        issue, when use_all_corners_of_extent is True, all four corners of the extent
        are used to calculate the minimum and maximum lan and lon values. The default is
        True.
    timeout : int or float, optional
        A number indicating how many seconds to wait for the client to make a connection
        and/or send a response. The default is 5.

    Returns
    -------
    gpd.GeoDataFrame
        A GeoDataFrame contraining the characteristics.

    Notes
    -----
    Haalt de karakteristieken op van een set van registratie objecten, gegeven een
    kenmerkenverzameling (kenset).

    De karakteristieken geven een samenvatting van een object zodat een verdere selectie
    gemaakt kan worden. Het past in een tweetrapsbenadering, waarbij de eerste stap
    bestaat uit het ophalen van de karakteristieken en de 2e stap uit het ophalen van de
    gewenste registratie objecten. Het resultaat van deze operatie is gemaximaliseerd op
    2000.
    """
    if not isinstance(bhr_class, type):
        raise TypeError(
            "First argument must be a class (a subclass of _BoreholeResearch), "
            "for example GeotechnicalBoreholeResearch. "
            "If you passed other arguments positionally, use keyword arguments "
            "instead, e.g. extent=[xmin, xmax, ymin, ymax]."
        )
    return bro._get_characteristics(bhr_class, **kwargs)


def get_data_in_extent(bhr_class=GeotechnicalBoreholeResearch, **kwargs):
    _check_first_argument(bhr_class)
    return bro._get_data_in_extent(bhr_class, **kwargs)


def _check_first_argument(bhr_class):
    if not isinstance(bhr_class, type):
        raise TypeError(
            "First argument must be a class (a subclass of _BoreholeResearch), "
            "for example GeotechnicalBoreholeResearch. "
            "If you passed other arguments positionally, use keyword arguments "
            "instead, e.g. extent=[xmin, xmax, ymin, ymax]."
        )
