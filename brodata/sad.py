from functools import partial

import geopandas as gpd
import pandas as pd

from . import bro


class SiteAssessmentData(bro.FileOrUrl):
    """Class to represent a Site Assessment Data (SAD) from the BRO."""

    _rest_url = "https://publiek.broservices.nl/sq/sad/v1"
    _xmlns = "http://www.broservices.nl/xsd/dssad-internal/1.1"
    _char = "SAD_C"

    def _read_contents(self, tree):
        ns = {
            "brocom": "http://www.broservices.nl/xsd/brocommon/3.0",
            "gml": "http://www.opengis.net/gml/3.2",
            "sadcommon": "http://www.broservices.nl/xsd/sadcommon-internal/1.1",
            "xmlns": self._xmlns,
        }
        sad = self._get_main_object(tree, "SAD_O", ns)

        for key in sad.attrib:
            setattr(self, key.split("}", 1)[1], sad.attrib[key])
        for child in sad:
            key = self._get_tag(child)
            if len(child) == 0:
                setattr(self, key, child.text)
            elif key == "geometry":
                setattr(self, key, self._read_geometry(child))
            elif key in ["registrationHistory"]:
                self._read_children_of_children(child)
            elif key == "standardizedLocation":
                self._read_standardized_location(child)
            elif key == "report":
                if hasattr(self, key):
                    self._raise_assumed_single(key)
                self.report = {}
                self._read_children_of_children(child, d=self.report)
            elif key == "measurementPoint":
                if not hasattr(self, key):
                    self.measurementPoint = []
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "MeasurementPoint":
                        mp = self._read_measurement_point(grandchild)
                        self.measurementPoint.append(mp)
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "mixedSampleAnalysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "MixedSampleAnalysis":
                        self._read_mixed_sample_analysis(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)

        if hasattr(self, "measurementPoint"):
            self.measurementPoint = pd.DataFrame(self.measurementPoint)
            if "deliveredLocation" in self.measurementPoint.columns:
                self.measurementPoint = gpd.GeoDataFrame(
                    self.measurementPoint, geometry="deliveredLocation"
                )
            if "name" in self.measurementPoint.columns:
                self.measurementPoint = self.measurementPoint.set_index("name")
        for key in [
            "boreholeSampleDescription",
            "soilSampling",
            "soilSampleAnalysis",
            "filter",
            "groundwaterSampling",
            "groundwaterSampleAnalysis",
            "mixedSampleAnalysis",
        ]:
            if hasattr(self, key):
                setattr(self, key, pd.DataFrame(getattr(self, key)))

    def _append_rows(self, key, rows):
        if not rows:
            return
        if not hasattr(self, key):
            setattr(self, key, [])
        getattr(self, key).extend(rows)

    def _read_mixed_sample_analysis(self, node):
        meta = {}
        analyses = []
        soil_samplings = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name"]:
                meta[f"mixedSampleAnalysis_{key}"] = child.text
            elif key in ["beginDepth", "endDepth"]:
                meta[key] = self._parse_float(child)
            elif key == "analysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "Analysis":
                        analyses.append(self._read_analysis(grandchild))
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "soilSampling":
                if len(child) == 0:
                    for attrib, val in child.attrib.items():
                        key2 = attrib.split("}", 1)[1]
                        if key2 == "href":
                            soil_samplings.append(val.lstrip("#"))
                else:
                    for grandchild in child:
                        key2 = self._get_tag(grandchild)
                        if key2 == "SoilSampling":
                            ss = self._read_soil_sampling(grandchild)
                            if "id" in ss:
                                soil_samplings.append(ss["id"])
                            elif "identification" in ss:
                                soil_samplings.append(ss["identification"])
                        else:
                            self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)
        if soil_samplings:
            meta["soilSampling"] = soil_samplings
        if analyses:
            self._append_rows(
                "mixedSampleAnalysis", [meta | row for row in analyses]
            )
        else:
            self._append_rows("mixedSampleAnalysis", [meta])

    def _read_measurement_point(self, node):
        d = {}
        borehole_nodes = []
        soil_sampling_nodes = []
        filter_nodes = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name", "date", "finalDepth", "type"]:
                d[key] = self._parse_text(child, key, to_float=["finalDepth"])
            elif key == "deliveredLocation":
                d[key] = self._read_geometry(child)
            elif key == "deliveredVerticalPosition":
                self._read_delivered_vertical_position(child, d=d)
            elif key == "boreholeSampleDescription":
                if self._check_single_child_with_tag(
                    child, "BoreholeSampleDescription"
                ):
                    child = child[0]
                borehole_nodes.append(child)
            elif key == "soilSampling":
                if self._check_single_child_with_tag(child, "SoilSampling"):
                    child = child[0]
                soil_sampling_nodes.append(child)
            elif key == "filter":
                if self._check_single_child_with_tag(child, "Filter"):
                    child = child[0]
                filter_nodes.append(child)
            else:
                self._warn_unknown_tag(key)

        mp_name = d.get("name", d.get("identification"))
        for child in borehole_nodes:
            self._read_borehole_sample_description(child, d, mp_name)
        for child in soil_sampling_nodes:
            self._read_soil_sampling(child, mp_name)
        for child in filter_nodes:
            self._read_filter(child, mp_name)

        return d

    def _read_filter(self, node, mp_name=None):
        d = {"measurementPoint": mp_name}
        gw_sampling_nodes = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name", "upperBoundary", "lowerBoundary"]:
                d[key] = self._parse_text(
                    child, key, to_float=["upperBoundary", "lowerBoundary"]
                )
            elif key == "deliveredVerticalPosition":
                self._read_delivered_vertical_position(child, d=d)
            elif key == "groundwaterSampling":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "GroundwaterSampling":
                        gw_sampling_nodes.append(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)

        self._append_rows("filter", [d])
        filter_ref = {
            "measurementPoint": mp_name,
            "filter_identification": d.get("identification"),
            "filter_name": d.get("name"),
        }
        for gw_node in gw_sampling_nodes:
            self._read_groundwater_sampling(gw_node, filter_ref)

    def _read_groundwater_sampling(self, node, filter_ref):
        d = dict(filter_ref)
        gsa_nodes = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name", "date"]:
                d[key] = self._parse_text(child, key)
            elif key == "groundwaterSampleAnalysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "GroundwaterSampleAnalysis":
                        gsa_nodes.append(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)

        self._append_rows("groundwaterSampling", [d])
        samp_ref = dict(filter_ref) | {
            "groundwaterSampling_identification": d.get("identification"),
            "groundwaterSampling_name": d.get("name"),
            "groundwaterSampling_date": d.get("date"),
        }
        for gsa_node in gsa_nodes:
            self._read_groundwater_sample_analysis(gsa_node, samp_ref)

    def _read_groundwater_sample_analysis(self, node, samp_ref):
        gsa_meta = dict(samp_ref)
        analyses = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name"]:
                gsa_meta[f"groundwaterSampleAnalysis_{key}"] = child.text
            elif key == "analysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "Analysis":
                        analyses.append(self._read_analysis(grandchild))
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)
        if analyses:
            self._append_rows(
                "groundwaterSampleAnalysis", [gsa_meta | row for row in analyses]
            )

    def _read_borehole_sample_description(self, node, d, mp_name=None):
        for child in node:
            key = self._get_tag(child)
            if key == "descriptiveBoreholeLog":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "DescriptiveBoreholeLog":
                        dbl = self._read_descriptive_borehole_log(grandchild)
                        layers = dbl.pop("layer", None)
                        for k, v in dbl.items():
                            d[k] = v
                        if isinstance(layers, pd.DataFrame) and not layers.empty:
                            rows = [
                                {"measurementPoint": mp_name} | row
                                for row in layers.to_dict(orient="records")
                            ]
                            self._append_rows("boreholeSampleDescription", rows)
                    else:
                        self._warn_unknown_tag(key2)
            elif key == "descriptionProcedure":
                d[key] = child.text
            else:
                self._warn_unknown_tag(key)

    def _read_soil_sampling(self, node, mp_name=None):
        d = {"measurementPoint": mp_name}
        for attrib, val in node.attrib.items():
            key = attrib.split("}", 1)[1]
            if key == "id":
                d[key] = val
        ssa_nodes = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name", "beginDepth", "endDepth", "date"]:
                d[key] = self._parse_text(
                    child, key, to_float=["beginDepth", "endDepth"]
                )
            elif key == "soilSampleAnalysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "SoilSampleAnalysis":
                        ssa_nodes.append(grandchild)
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)

        self._append_rows("soilSampling", [d])
        ss_ref = {
            "measurementPoint": mp_name,
            "soilSampling_id": d.get("id"),
            "soilSampling_identification": d.get("identification"),
            "soilSampling_name": d.get("name"),
            "beginDepth": d.get("beginDepth"),
            "endDepth": d.get("endDepth"),
            "date": d.get("date"),
        }
        for ssa_node in ssa_nodes:
            self._read_soil_sample_analysis(ssa_node, ss_ref)
        return d

    def _read_soil_sample_analysis(self, node, ss_ref):
        ssa_meta = dict(ss_ref)
        analyses = []
        for child in node:
            key = self._get_tag(child)
            if key in ["identification", "name"]:
                ssa_meta[f"soilSampleAnalysis_{key}"] = child.text
            elif key == "analysis":
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 == "Analysis":
                        analyses.append(self._read_analysis(grandchild))
                    else:
                        self._warn_unknown_tag(key2)
            else:
                self._warn_unknown_tag(key)
        if analyses:
            self._append_rows(
                "soilSampleAnalysis", [ssa_meta | row for row in analyses]
            )

    def _read_analysis(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "identification",
                "quantity",
                "parameter",
                "analysisMeasurementValue",
                "condition",
                "limitSymbol",
            ]:
                to_float = ["analysisMeasurementValue"]
                d[key] = self._parse_text(child, key, to_float=to_float)
                if key == "analysisMeasurementValue" and "uom" in child.attrib:
                    d["uom"] = child.attrib["uom"]
            else:
                self._warn_unknown_tag(key)
        return d


cl = SiteAssessmentData

get_bro_ids_of_bronhouder = partial(bro._get_bro_ids_of_bronhouder, cl)
get_bro_ids_of_bronhouder.__doc__ = bro._get_bro_ids_of_bronhouder.__doc__

get_data_for_bro_ids = partial(bro._get_data_for_bro_ids, cl)
get_data_for_bro_ids.__doc__ = bro._get_data_for_bro_ids.__doc__

get_characteristics = partial(bro._get_characteristics, cl)
get_characteristics.__doc__ = bro._get_characteristics.__doc__

get_data_in_extent = partial(bro._get_data_in_extent, cl)
get_data_in_extent.__doc__ = bro._get_data_in_extent.__doc__
