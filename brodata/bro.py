import logging
import os
import types
from abc import ABC, abstractmethod
from io import StringIO
from xml.etree import ElementTree
from zipfile import ZipFile

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
import shapely
from pyproj import Transformer
from shapely.geometry import MultiPolygon, Point, Polygon

from . import gml, util

logger = logging.getLogger(__name__)


# %%
def _get_bro_ids_of_bronhouder(cl, bronhouder):
    """
    Retrieve list of BRO (Basisregistratie Ondergrond) IDs for a given bronhouder.

    This function sends a GET request to the REST API to fetch the BRO IDs associated
    with the specified bronhouder. If the request is unsuccessful, it logs an error
    message.

    Parameters
    ----------
    bronhouder : str
        The identifier for the bronhouder to retrieve the associated BRO IDs.

    Returns
    -------
    list or None
        A list of BRO IDs if the request is successful. Returns `None` if the request
        fails.
    """
    url = f"{cl._rest_url}/bro-ids?"
    params = {"bronhouder": bronhouder}
    req = util.get_with_rate_limit(url, params=params)
    if req.status_code > 200:
        logger.error(req.json()["errors"][0]["message"])
        return
    bro_ids = req.json()["broIds"]
    return bro_ids


def _get_characteristics(
    cl,
    extent=None,
    tmin=None,
    tmax=None,
    x=None,
    y=None,
    radius=1000.0,
    epsg=28992,
    to_file=None,
    redownload=False,
    use_all_corners_of_extent=True,
    timeout=5,
    zipfile=None,
):
    """
    Get characteristics of a set of registered objects for a given object class.

    The maximum number of objects that can be retrieved is 2000 for a single request.

    Parameters
    ----------
    extent : list, tuple, shapely.geometry.Polygon or shapely.geometry.MultiPolygon, optional
        Download the characteristics within extent ([xmin, xmax, ymin, ymax]) or
        within the bounds of a polygon. The default is None.
    tmin : str or pd.Timestamp, optional
        The minimum registrationPeriod of the requested characteristics. The default is
        None.
    tmax : str or pd.Timestamp, optional
        The maximum registrationPeriod of the requested characteristics. The default is
        None.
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
    redownload : bool, optional
        When the downloaded file exists in to_file, read from this file when redownload
        is False. If redownload is True, download the data again from the BRO-servers.
        The default is False.
    use_all_corners_of_extent : bool, optional
        Because the extent by default is given in epsg 28992, some locations along the
        border of a requested extent will not be returned in the result. To solve this
        issue, when use_all_corners_of_extent is True, all four corners of the extent
        are used to calculate the minimum and maximum lan and lon values. The default is
        True.
    timeout : int or float, optional
        A number indicating how many seconds to wait for the client to make a connection
        and/or send a response. The default is 5.
    zipfile : zipfile.ZipFile, optional
        A zipfile-object. When not None, zipfile is used to read previously downloaded
        data from. The default is None.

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
    if zipfile is None and (
        redownload or to_file is None or not os.path.isfile(to_file)
    ):
        url = f"{cl._rest_url}/characteristics/searches?"

        data = {}
        if tmin is not None or tmax is not None:
            data["registrationPeriod"] = {}
            if tmin is not None:
                beginDate = pd.to_datetime(tmin).strftime("%Y-%m-%d")
                data["registrationPeriod"]["beginDate"] = beginDate
            if tmax is not None:
                endDate = pd.to_datetime(tmax).strftime("%Y-%m-%d")
                data["registrationPeriod"]["endDate"] = endDate
        if (x is None or y is None) and extent is None:
            raise (Exception("Please specify either extent or x, y and radius"))

        transformer = Transformer.from_crs(epsg, 4326)
        data["area"] = {}
        if x is not None and y is not None:
            lat, lon = transformer.transform(x, y)
            data["area"]["enclosingCircle"] = {
                "center": {"lat": lat, "lon": lon},
                "radius": radius / 1000,
            }
        if extent is not None:
            if isinstance(extent, (Polygon, MultiPolygon)):
                xmin, ymin, xmax, ymax = extent.bounds
            else:
                xmin, xmax, ymin, ymax = extent

            lat_ll, lon_ll = transformer.transform(xmin, ymin)
            lat_ur, lon_ur = transformer.transform(xmax, ymax)
            if use_all_corners_of_extent:
                lat_ul, lon_ul = transformer.transform(xmin, ymax)
                lat_lr, lon_lr = transformer.transform(xmax, ymin)
                lat_ll = min(lat_ll, lat_lr)
                lon_ll = min(lon_ll, lon_ul)
                lat_ur = max(lat_ul, lat_ur)
                lon_ur = max(lon_lr, lon_ur)

            data["area"]["boundingBox"] = {
                "lowerCorner": {"lat": lat_ll, "lon": lon_ll},
                "upperCorner": {"lat": lat_ur, "lon": lon_ur},
            }
        req = util.post_with_rate_limit(url, json=data, timeout=timeout)
        if req.status_code > 200:
            root = ElementTree.fromstring(req.text)
            FileOrUrl._check_for_rejection(root)
            # if reading of the rejection message failed, raise a more general error
            raise (Exception((f"Retieving data from {url} failed")))

        if to_file is not None:
            with open(to_file, "w") as f:
                f.write(req.text)

        # read results
        tree = ElementTree.fromstring(req.text)
    else:
        if zipfile is not None:
            with zipfile.open(to_file) as f:
                tree = ElementTree.parse(f).getroot()
        else:
            tree = ElementTree.parse(to_file).getroot()

    ns = {"xmlns": cl._xmlns}
    data = []
    for gmw in tree.findall(f".//xmlns:{cl._char}", ns):
        d = {}
        for key in gmw.attrib:
            d[key.split("}", 1)[1]] = gmw.attrib[key]
        for child in gmw:
            key = util._get_tag(child)
            if len(child) == 0:
                d[key] = child.text
            elif key == "standardizedLocation" or key == "deliveredLocation":
                d[key] = FileOrUrl._read_geometry(child)
            elif key.endswith(("Date", "Overview")) or key in ["startTime", "endTime"]:
                d[key] = child[0].text
            elif key in ["diameterRange", "screenPositionRange"]:
                for grandchild in child:
                    key = util._get_tag(grandchild)
                    d[key] = grandchild.text
            elif key == "licence":
                for grandchild in child:
                    key2 = grandchild.tag.split("}", 1)[1]
                    for greatgrandchild in grandchild:
                        key3 = greatgrandchild.tag.split("}", 1)[1]
                        if key3 == "identificationLicence":
                            d[key] = greatgrandchild.text
                        else:
                            logger.warning(f"Unknown key: {key2}")
            elif key == "realisedInstallation":
                for grandchild in child:
                    key2 = grandchild.tag.split("}", 1)[1]
                    for greatgrandchild in grandchild:
                        key3 = greatgrandchild.tag.split("}", 1)[1]
                        if key3 == "installationFunction":
                            d[key] = greatgrandchild.text
                        else:
                            logger.warning(f"Unknown key: {key2}")

            else:
                logger.warning(f"Unknown key: {key}")
        data.append(d)

    gdf = objects_to_gdf(data)
    if zipfile is not None and extent is not None and isinstance(gdf, gpd.GeoDataFrame):
        if isinstance(extent, (Polygon, MultiPolygon)):
            gdf = gdf[gdf.intersects(extent)]
        else:
            gdf = gdf.cx[extent[0] : extent[1], extent[2] : extent[3]]
    return gdf


def _get_data_in_extent(
    bro_cl,
    extent=None,
    timeout=5,
    silent=False,
    to_path=None,
    to_zip=None,
    redownload=False,
    geometry=None,
    to_gdf=True,
    index="broId",
    continue_on_error=False,
    progress_callback=None,
):
    """
    Retrieve data within a specified extent for a certain bro-class.

    Parameters
    ----------
    bro_cl : class
        brodata class.
    extent : str or object, optional
        Spatial extent to query. If a string, interpreted as a zip file path.
    timeout : int, default=5
        Timeout in seconds for data retrieval requests.
    silent : bool, default=False
        If True, disables progress bars and reduces logging output.
    to_path : str, optional
        Directory path to save downloaded files.
    to_zip : str, optional
        Path to a zip file to read from or save data to.
    redownload : bool, default=False
        If True, forces redownload of data even if files exist.
    geometry : str or object, optional
        Geometry specification for the output GeoDataFrame.
    to_gdf : bool, default=True
        If True, converts the output to a GeoDataFrame.
    index : str, default="broId"
        Column name to use as index in the output GeoDataFrame.
    continue_on_error : bool, default=False
        If True, continues processing other items if an error occurs.
    progress_callback : function, optional
        A callback function that takes two arguments (current, total) to report
        progress. If None, no progress reporting is done. Defaults to None.

    Returns
    -------
    gdf : GeoDataFrame
        GeoDataFrame containing the retrieved data objects, indexed by the specified
        column.

    Raises
    ------
    Exception
        If invalid arguments are provided or data retrieval fails (unless
       continue_on_error is True).

    Notes
    -----
    - If `extent` is a string, it is treated as a zip file path and `to_zip` must not
        be provided.
    - Data can be read from or saved to zip archives or directories, depending on the
        provided arguments.
    - Progress is displayed unless `silent` is True.
    """
    if isinstance(extent, str):
        if to_zip is not None:
            raise (Exception("When extent is a string, do not supply to_zip"))
        to_zip = extent
        extent = None
        redownload = False
    zipfile = None
    _files = None
    if to_zip is not None:
        if not redownload and os.path.isfile(to_zip):
            logger.info(f"Reading data from {to_zip}")
            zipfile = ZipFile(to_zip)
        else:
            if to_path is None:
                to_path = os.path.splitext(to_zip)[0]
            remove_path_again = not os.path.isdir(to_path)
            _files = []

    # get gwm characteristics
    logger.info(f"Getting characteristics in extent: {extent}")
    to_file = None
    if zipfile is not None or to_path is not None:
        to_file = "characteristics.xml"
        if zipfile is None:
            to_file = os.path.join(to_path, to_file)
            if _files is not None:
                _files.append(to_file)
    if to_path is not None and not os.path.isdir(to_path):
        os.makedirs(to_path)

    char = _get_characteristics(
        bro_cl, extent=extent, to_file=to_file, redownload=redownload, zipfile=zipfile
    )

    data = _get_data_for_bro_ids(
        bro_cl,
        char.index,
        timeout=timeout,
        silent=silent,
        to_path=to_path,
        zipfile=zipfile,
        redownload=redownload,
        continue_on_error=continue_on_error,
        progress_callback=progress_callback,
        _files=_files,
    )
    if zipfile is not None:
        zipfile.close()
    if zipfile is None and to_zip is not None:
        util._save_data_to_zip(to_zip, _files, remove_path_again, to_path)

    gdf = objects_to_gdf(data, geometry, to_gdf, index)

    return gdf


def _get_data_for_bro_ids(
    bro_cl,
    bro_ids,
    timeout=5,
    silent=False,
    to_path=None,
    zipfile=None,
    redownload=False,
    continue_on_error=False,
    desc=None,
    progress_callback=None,
    _files=None,
):
    """
    Retrieve data for a list of specified bro_ids for a certain bro-class.

    Parameters
    ----------
    bro_cl : class
        brodata class.
    bro_ids : list of strings
        A list of bro-ids to donnload data for.
    timeout : int, default=5
        Timeout in seconds for data retrieval requests.
    silent : bool, default=False
        If True, disables progress bars and reduces logging output.
    to_path : str, optional
        Directory path to save downloaded files.
    zipfile : zipfile.ZipFile, optional
        A zipfile-object. When not None, zipfile is used to read previously downloaded
        data from. The default is None.
    redownload : bool, default=False
        If True, forces redownload of data even if files exist.
    continue_on_error : bool, default=False
        If True, continues processing other items if an error occurs.
    desc : str, optional
        Description for the progress bar. The default is None.
    progress_callback : function, optional
        A callback function that takes two arguments (current, total) to report
        progress. If None, no progress reporting is done. Defaults to None.

    Returns
    -------
    data : dictionary
        A dictionary with the bro-ids as keys, and the data as values.

    Raises
    ------
    Exception
        If invalid arguments are provided or data retrieval fails (unless
       continue_on_error is True).

    Notes
    -----
    - Data can be read from or saved to zip archives or directories, depending on the
        provided arguments.
    - Progress is displayed unless `silent` is True.
    """
    data = {}
    if isinstance(bro_ids, str):
        bro_ids = [bro_ids]
    total = len(bro_ids)
    for i, bro_id in util.tqdm(
        enumerate(bro_ids), total=total, disable=silent, desc=desc
    ):
        if progress_callback is not None:
            progress_callback(i, total)
        if zipfile is not None:
            fname = f"{bro_id}.xml"
            data[bro_id] = bro_cl(fname, zipfile=zipfile)
            continue
        to_file = None
        if to_path is not None:
            to_file = os.path.join(to_path, f"{bro_id}.xml")
            if _files is not None:
                _files.append(to_file)
            if not redownload and os.path.isfile(to_file):
                data[bro_id] = bro_cl(to_file)
                continue
        kwargs = {"to_file": to_file, "timeout": timeout}
        if continue_on_error:
            try:
                data[bro_id] = bro_cl.from_bro_id(bro_id, **kwargs)
            except Exception as e:
                logger.error("Error retrieving %s: %s", bro_id, e)
        else:
            data[bro_id] = bro_cl.from_bro_id(bro_id, **kwargs)

    return data


def objects_to_gdf(
    data,
    geometry=None,
    to_gdf=True,
    index="broId",
    from_crs=None,
    to_crs=28992,
):
    if not to_gdf:
        return data
    if isinstance(data, list):
        df = pd.DataFrame(data)
    else:
        df = pd.DataFrame([data[key].to_dict() for key in data])

    if index is not None and not df.empty:
        if isinstance(index, str):
            if index in df.columns:
                df = df.set_index(index)
        elif np.all([x in df.columns for x in index]):
            # we assume index is an iterable (list), to form a MultiIndex
            df = df.set_index(index)
    if geometry is None:
        if "deliveredLocation" in df:
            geometry = "deliveredLocation"
            if from_crs is None:
                from_crs = 28992
        elif "standardizedLocation" in df:
            geometry = "standardizedLocation"
            if from_crs is None:
                from_crs = 4258
        else:
            return df
    gdf = gpd.GeoDataFrame(df, geometry=geometry, crs=from_crs)
    if to_crs is not None and from_crs is not None and to_crs != from_crs:
        gdf = gdf.to_crs(to_crs)
    return gdf


class FileOrUrl(ABC):
    """
    A class for parsing and handling XML data from files, URLs, or zipped files.

    Supports fetching XML data from local files or remote URLs. It also handles
    rejection checks and extracts data into object attributes. Data is parsed
    recursively and can be converted to a dictionary.

    Attributes:
        Instance variables are dynamically set based on the XML content.

    Methods:
        __init__(url_or_file, zipfile=None, timeout=5, to_file=None, **kwargs):
            Parses XML from a URL, file, or zipped file, and initializes the object.

        from_bro_id(bro_id, **kwargs):
            Fetches XML data from a REST service based on a given 'bro_id'.

        to_dict():
            Converts instance attributes to a dictionary, excluding methods and
            private attributes.
    """

    def __init__(
        self,
        url_or_file,
        zipfile=None,
        timeout=5,
        to_file=None,
        redownload=True,
        max_retries=2,
        **kwargs,
    ):
        # CSV
        if url_or_file.endswith(".csv"):
            if zipfile is not None:
                self._read_csv(StringIO(zipfile.read(url_or_file)), **kwargs)
            else:
                self._read_csv(url_or_file, **kwargs)
        # XML or URL
        else:
            if zipfile is not None:
                root = ElementTree.fromstring(zipfile.read(url_or_file))
            elif url_or_file.startswith("http"):
                if redownload or to_file is None or not os.path.isfile(to_file):
                    params = {}
                    if "tmin" in kwargs and kwargs["tmin"] is not None:
                        tmin = kwargs.pop("tmin")
                        tmin = pd.to_datetime(tmin).strftime("%Y-%m-%d")
                        params["observationPeriodBeginDate"] = tmin
                    if "tmax" in kwargs and kwargs["tmax"] is not None:
                        tmax = kwargs.pop("tmax")
                        tmax = pd.to_datetime(tmax).strftime("%Y-%m-%d")
                        params["observationPeriodEndDate"] = tmax
                    if max_retries > 1:
                        adapter = requests.adapters.HTTPAdapter(max_retries=max_retries)
                        session = requests.Session()
                        session.mount("https://", adapter)
                        util.wait_for_rate_limit(url_or_file)
                        req = session.get(url_or_file, params=params, timeout=timeout)
                    else:
                        req = util.get_with_rate_limit(
                            url_or_file, params=params, timeout=timeout
                        )
                    if not req.ok:
                        if req.reason == "Bad Request":
                            root = ElementTree.fromstring(req.text)
                            FileOrUrl._check_for_rejection(root)
                        raise Exception(f"Retrieving data from {url_or_file} failed")
                    if to_file is not None:
                        with open(to_file, "w") as f:
                            f.write(req.text)
                    root = ElementTree.fromstring(req.text)
                    FileOrUrl._check_for_rejection(root)
                else:
                    tree = ElementTree.parse(to_file)
                    root = tree.getroot()
            else:
                tree = ElementTree.parse(url_or_file)
                root = tree.getroot()

            self._read_contents(root, **kwargs)

    def __repr__(self):
        # retrieve properties if they exist
        propdict = {"broId": "broId"}
        props = {}
        for key in propdict:
            if hasattr(self, key):
                props[propdict[key]] = getattr(self, key)
        if hasattr(self, "deliveredLocation"):
            if isinstance(self.deliveredLocation, Point):
                props["x"] = self.deliveredLocation.x
                props["y"] = self.deliveredLocation.y
        name = util._format_repr(self, props)
        return name

    @abstractmethod
    def _read_contents(self, tree, **kwargs):
        """Each subclass must overload _read_contents to parse XML result."""

    def _read_csv(self, *args, **kwargs):
        raise NotImplementedError(
            f"Class {self.__class__.__name__} does not support reading from CSV files."
        )

    @classmethod
    def from_bro_id(cls, bro_id, **kwargs):
        if not hasattr(cls, "_rest_url"):
            raise (NotImplementedError(f"No rest-service defined for {cls.__name__}"))

        return cls(f"{cls._rest_url}/objects/{bro_id}", **kwargs)

    def to_dict(self):
        d = {}
        for attrib in dir(self):
            if attrib.startswith("_"):
                continue
            value = getattr(self, attrib)
            if type(value) is types.MethodType:
                continue
            d[attrib] = value
        return d

    @staticmethod
    def _check_for_rejection(tree):
        ns = {"brocom": "http://www.broservices.nl/xsd/brocommon/3"}
        response_type = tree.find("brocom:responseType", ns)
        if response_type is not None and response_type.text == "rejection":
            criterionError = tree.find("brocom:criterionError", ns)
            if criterionError is None:
                rejection_reason = tree.find("brocom:rejectionReason", ns)
                if rejection_reason is None:
                    msg = "Unknown rejection reason"
                else:
                    msg = rejection_reason.text
            else:
                specification = criterionError.find("brocom:specification", ns)
                if specification is None:
                    msg = "Unknown specification"
                else:
                    msg = specification.text
            raise (ValueError(msg))

    @staticmethod
    def _get_tag(node):
        return util._get_tag(node)

    def _get_main_object(self, tree, object_name=None, ns=None):
        if object_name is None:
            object_name = self._object_name
        if ns is None:
            ns = {"xmlns": self._xmlns}
        if isinstance(object_name, list):
            for name in object_name:
                objects = tree.findall(f".//xmlns:{name}", ns)
                if objects:
                    break
        else:
            objects = tree.findall(f".//xmlns:{object_name}", ns)
        if len(objects) > 1:
            raise (Exception(f"Only one {object_name} supported"))
        elif len(objects) == 0:
            raise (Exception(f"No {object_name} found"))
        return objects[0]

    def _warn_unknown_tag(self, tag, parent=None):
        class_name = self.__class__.__name__
        bro_id = getattr(self, "broId", "")
        util._warn_unknown_tag(tag, parent, class_name, bro_id)

    def _raise_assumed_single(self, key):
        raise ValueError(
            f"Assumed there is only one {key} in {self.__class__.__name__} {getattr(self, 'broId', '')}"
        )

    def _check_single_child_with_tag(self, node, tag):
        return len(node) == 1 and self._get_tag(node[0]) == tag

    def _read_children_of_children(self, node, d=None, to_float=None, to_int=None):
        if to_float is not None and isinstance(to_float, str):
            to_float = [to_float]
        if to_int is not None and isinstance(to_int, str):
            to_int = [to_int]
        if len(node) == 0:
            key = node.tag.split("}", 1)[1]
            if d is None:
                setattr(self, key, FileOrUrl._parse_text(node, key, to_float, to_int))
            else:
                d[key] = FileOrUrl._parse_text(node, key, to_float, to_int)
        else:
            for child in node:
                self._read_children_of_children(
                    child, d=d, to_float=to_float, to_int=to_int
                )

    @staticmethod
    def _parse_text(node, key, to_float=None, to_int=None):
        if to_float is not None and key in to_float:
            return FileOrUrl._parse_float(node)
        if to_int is not None and key in to_int:
            return int(node.text)
        return node.text

    @staticmethod
    def _parse_float(node):
        if node.text is None:
            return np.nan
        return float(node.text)

    def _read_delivered_location(self, node):
        for child in node:
            key = self._get_tag(child)
            if key == "location":
                setattr(self, "deliveredLocation", self._read_geometry(child))
            elif key == "horizontalPositioningDate":
                setattr(self, key, self._read_date(child))
            elif key == "horizontalPositioningMethod":
                setattr(self, key, child.text)
            elif key == "horizontalPositioningOperator":
                setattr(self, key, self._read_operator(child))
            else:
                self._warn_unknown_tag(key)

    def _read_operator(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "chamberOfCommerceNumber",
                "europeanCompanyRegistrationNumber",
            ]:
                d[key] = child.text
            else:
                self._warn_unknown_tag(key)
        return d

    def _read_standardized_location(self, node):
        for child in node:
            key = self._get_tag(child)
            if key == "location":
                setattr(self, "standardizedLocation", self._read_geometry(child))
            elif key == "coordinateTransformation":
                setattr(self, key, child.text)
            else:
                self._warn_unknown_tag(key)

    def _read_delivered_vertical_position(self, node, d=None):
        for child in node:
            key = self._get_tag(child)
            if key == "verticalPositioningDate":
                value = self._read_date(child)
            elif key == "offset":
                if child.text is None:
                    value = np.nan
                else:
                    value = float(child.text)
            elif key == "verticalPositioningOperator":
                value = self._read_operator(child)
            else:
                value = child.text

            if d is None:
                setattr(self, key, value)
            else:
                d[key] = value

    def _read_lifespan(self, node, d=None):
        for child in node:
            key = self._get_tag(child)
            if key in ["startDate", "startTime", "endTime"]:
                if d is None:
                    setattr(self, key, self._read_date(child))
                else:
                    d[key] = self._read_date(child)
            else:
                self._warn_unknown_tag(key)

    def _read_validity_period(self, node, d=None):
        for child in node:
            key = self._get_tag(child)
            if key in ["startValidity", "endValidity"]:
                if d is None:
                    setattr(self, key, self._read_date(child))
                else:
                    d[key] = self._read_date(child)
            else:
                self._warn_unknown_tag(key)

    @staticmethod
    def _read_geometry(node):
        assert len(node) == 1
        tag = node[0].tag.split("}")[-1]
        if tag == "pos":
            x, y = tuple(map(float, node[0].text.strip().split()))
            if FileOrUrl._is_epsg_4258(node):
                x, y = y, x
            return Point(x, y)
        geometry = gml.parse_geometry(node[0])
        if FileOrUrl._is_epsg_4258(node[0]):
            geometry = shapely.transform(
                geometry, lambda x, y: (y, x), interleaved=False
            )
        return geometry

    @staticmethod
    def _is_epsg_4258(node):
        srsName = "urn:ogc:def:crs:EPSG::4258"
        return "srsName" in node.attrib and node.attrib["srsName"] == srsName

    @staticmethod
    def _read_date(node):
        ns = {"brocom": "http://www.broservices.nl/xsd/brocommon/3.0"}
        date = node.find("brocom:date", ns)
        if date is None:
            date = node.find("brocom:yearMonth", ns)
        if date is None:
            date = node.find("brocom:year", ns)
        if date is None:
            return pd.NaT
        return pd.to_datetime(date.text)

    @staticmethod
    def _read_time_instant(node):
        ns = {"gml": "http://www.opengis.net/gml/3.2"}
        time_instant = node.find("gml:TimeInstant", ns)
        time_position = time_instant.find("gml:timePosition", ns)
        return pd.to_datetime(time_position.text)

    def _read_data_array(self, node, columns=None):
        if self._check_single_child_with_tag(node, "DataArray"):
            node = node[0]
        values = None
        for child in node:
            key = self._get_tag(child)
            if key == "encoding":
                ns = {"swe": "http://www.opengis.net/swe/2.0"}
                text_encoding = child.find("swe:TextEncoding", ns)
                encoding = text_encoding.attrib.copy()
            elif key in ["elementCount", "elementType"]:
                pass
            elif key == "values":
                if child.text is not None and child.text.strip():
                    values = pd.read_csv(
                        StringIO(child.text),
                        header=None,
                        decimal=encoding["decimalSeparator"],
                        sep=encoding["tokenSeparator"],
                        lineterminator=encoding["blockSeparator"],
                        na_values=-999999,
                    )
                    if columns is not None and len(columns) == values.shape[1]:
                        values.columns = columns
                else:
                    values = pd.DataFrame(columns=columns)
            else:
                self._warn_unknown_tag(key)
        return values

    def _read_descriptive_borehole_log(self, node):
        d = {}
        for child in node:
            key = self._get_tag(child)
            if key in [
                "descriptionQuality",
                "describedSamplesQuality",
                "continuouslySampled",
                "descriptionLocation",
                "describedMaterial",
                "sampleMoistness",
                "boreholeLogChecked",
            ]:
                d[key] = child.text
            elif key == "layer":
                if key not in d:
                    d[key] = []
                if self._check_single_child_with_tag(child, "Layer"):
                    child = child[0]
                layer = {}
                for grandchild in child:
                    key2 = self._get_tag(grandchild)
                    if key2 in ["upperBoundary", "lowerBoundary"]:
                        layer[key2] = self._parse_float(grandchild)
                    elif key2 in [
                        "upperBoundaryDetermination",
                        "lowerBoundaryDetermination",
                        "anthropogenic",
                        "activityType",
                        "specialMaterial",
                        "slant",
                        "internalStructureIntact",
                        "bedded",
                        "compositeLayer",
                        "bedding",
                        "rooted",
                        "identification",
                        "structure",
                    ]:
                        layer[key2] = grandchild.text
                    elif key2 == "soil":
                        self._read_soil(grandchild, layer)
                    elif key2 == "rock":
                        self._read_rock(grandchild, layer)
                    elif key2 == "soilType":
                        for greatgrandchild in grandchild:
                            key2 = self._get_tag(greatgrandchild)
                            if key2 in ["soilName", "sandMedianClass"]:
                                layer[key2] = greatgrandchild.text
                    elif key2 == "particularConstituent":
                        for greatgrandchild in grandchild:
                            key2 = self._get_tag(greatgrandchild)
                            if key2 in ["ConstituentType"]:
                                layer[key2] = greatgrandchild.text
                    else:
                        self._warn_unknown_tag(key2)
                d[key].append(layer)
            else:
                self._warn_unknown_tag(key)
        if "layer" in d:
            d["layer"] = pd.DataFrame(d["layer"])
        return d

    def _read_soil(self, node, d):
        for child in node:
            key = self._get_tag(child)
            if key in [
                "geotechnicalSoilName",
                "soilNameNEN5104",
                "gravelContentClassNEN5104",
                "organicMatterContentClassNEN5104",
                "colour",
                "mottled",
                "interbedding",
                "carbonateContentClass",
                "organicMatterContentClass",
                "crossBedding",
                "gradedBedding",
                "mixed",
                "mixingType",
                "gravelMedianClass",
                "fineGravelContentClass",
                "mediumCoarseGravelContentClass",
                "veryCoarseGravelContentClass",
                "sandMedianClass",
                "sandSortingNEN5104",
                "peatType",
                "organicSoilTexture",
                "fineSoilConsistency",
                "organicSoilConsistency",
                "peatTensileStrength",
                "geotechnicalDepositionalCharacteristic",
                "depositionalAge",
                "classificationLoamBased",
                "pedologicalSoilName",
                "structureType",
                "estimatedDensity",
                "ripeningClass",
                "vertic",
                "containsShellMatter",
                "containsGravel",
                "gravelContentClass",
                "chunk",
                "moistness",
                "shellMatterContentClassArchive",
            ]:
                d[key] = child.text
            elif key in ["estimatedOrganicMatterContent", "estimatedClayContent"]:
                d[key] = float(child.text)
            elif key in ["tertiaryConstituent", "dispersedInhomogeneity"]:
                if key not in d:
                    d[key] = []
                d[key].append(child.text)
            elif key == "grainshape":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["sizeFraction", "angularity", "sphericity"]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            elif key == "incompleteFractionSpecification":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["estimatedOrganicMatterContent", "estimatedClayContent"]:
                        d[key] = float(grandchild.text)
                    else:
                        self._warn_unknown_tag(key)
            elif key == "stain":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["stainColour", "mottlingDensity", "evenlyMottled"]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            elif key == "soilAggregate":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in [
                        "aggregateShape",
                        "angularity",
                        "roughness",
                        "aggregateLengthClass",
                        "poreAbundanceClass",
                        "horizontallyAligned",
                        "disintegrating",
                    ]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            elif key == "fractionDistribution":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in [
                        "estimatedGravelContent",
                        "estimatedShellMatterContent",
                        "estimatedOrganicMatterContent",
                        "estimatedFineFractionContent",
                    ]:
                        d[key] = float(grandchild.text)
                    elif key == "fineFractionDistribution":
                        for greatgrandchild in grandchild:
                            key = self._get_tag(greatgrandchild)
                            if key in [
                                "estimatedClayContent",
                                "estimatedSiltContent",
                                "estimatedSandContent",
                            ]:
                                d[key] = float(greatgrandchild.text)
                            else:
                                self._warn_unknown_tag(key)
                    else:
                        self._warn_unknown_tag(key)
            elif key == "munsellColour":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["munsellHue", "munsellValue", "munsellChroma"]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            elif key == "sandFraction":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["sandMedianClass", "sandSorting"]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            elif key == "peatFraction":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key == "peatConstituent":
                        for greatgrandchild in grandchild:
                            key = self._get_tag(greatgrandchild)
                            if key in ["plantRemainType", "archiveClass"]:
                                d[key] = greatgrandchild.text
                            else:
                                self._warn_unknown_tag(key)
                    else:
                        self._warn_unknown_tag(key)
            else:
                self._warn_unknown_tag(key)

    def _read_rock(self, node, d):
        for child in node:
            key = self._get_tag(child)
            if key in [
                "rockType",
                "cementType",
                "colour",
                "carbonateContentClass",
                "crossBedding",
                "gradedBedding",
                "voidsPresent",
                "voidDistribution",
                "stability",
                "strengthClass",
                "weathered",
            ]:
                d[key] = child.text
            elif key in ["tertiaryRockConstituent", "dispersedInhomogeneity"]:
                if key not in d:
                    d[key] = []
                d[key].append(child.text)
            elif key == "weatheringDegree":
                for grandchild in child:
                    key = self._get_tag(grandchild)
                    if key in ["discolouration", "disintegration", "decomposition"]:
                        d[key] = grandchild.text
                    else:
                        self._warn_unknown_tag(key)
            else:
                self._warn_unknown_tag(key)


def get_bronhouders(index="kvk", **kwargs):
    """
    Get the name, kvk-number and the identifier of bronhouders (data owners).

    Parameters
    ----------
    index : string, optional
        The column to set as the index of the resulting DataFrame. The default is "kvk".
    **kwargs : dict
        Kwargs are passed onto pandas.read_json().

    Returns
    -------
    df : pd.DataFrame
        A Pandas DataFrame, with one row per bronhouder.

    """
    url = "https://bromonitor.nl/api/rapporten/bronhouders"
    df = pd.read_json(url, **kwargs)
    if index is not None:
        df = df.set_index(index)
    return df


def get_brondocumenten_per_bronhouder(index=("kvk", "type"), timeout=5, **kwargs):
    """
    Get the number of documents per bronhouder (data owner).

    Parameters
    ----------
    index : str, tuple or list, optional
        The column(s) to set as the index of the resulting DataFrame. The default is
        "kvk" and "type".
    timeout : int or float, optional
        A number indicating how many seconds to wait for the client to make a connection
        and/or send a response. The default is 5.
    **kwargs : dict
        Kwargs are passed onto pandas.DataFrame().

    Returns
    -------
    df : pd.DataFrame
        A Pandas DataFrame, with one row per combination of bronhouder and data-type.

    """
    url = "https://bromonitor.nl/api/rapporten/brondocumenten-per-bronhouder"
    r = util.get_with_rate_limit(url, timeout=timeout)
    if not r.ok:
        raise (Exception("Download of brondocumenten per bronhouder failed"))
    df = pd.DataFrame(r.json()["data"], **kwargs)
    if "key" in df.columns:
        df = pd.concat((pd.DataFrame(list(df["key"])), df.drop(columns="key")), axis=1)
    if index is not None:
        if isinstance(index, tuple):
            index = list(index)
        df = df.set_index(index)
    return df


def get_kvk_df(fn_bronhouder_kvk=None):
    """
    Read manually saved table of KVK and Organisatienaam to DataFrame.

    from https://basisregistratieondergrond.nl/service-contact/formulieren/aangemeld-bro/
    :param fn_bronhouder_kvk: str, filename of the file with bronhouder and kvk numbers
    :return: pandas DataFrame with kvk as index and column 'Organisatienaam' and 'Bronhouder'
    """
    if fn_bronhouder_kvk is None:
        fn_bronhouder_kvk = os.path.join(
            os.path.dirname(__file__), "data", "bronhouder_kvk.txt"
        )

    df_bron_kvk = pd.read_csv(
        fn_bronhouder_kvk,
        sep=";",  # is a dummy value, data will be split later on the last | sign
        dtype=str,
        header=None,
        names=["all_data"],
        skipinitialspace=True,
        comment="#",
    )

    # split column all_data into bronhouder and kvk, using last | sign; both as string type
    # mind that index has string type, as that is format provided in brodata downloads
    df_bron_kvk[["Organisatienaam", "KVK-nummer"]] = (
        df_bron_kvk["all_data"].str.rsplit("|", n=1, expand=True).astype(str)
    )
    df_bron_kvk = df_bron_kvk.drop(columns=["all_data"])

    # add column Bronhouder, value is True when (​B) in kvk
    df_bron_kvk["Bronhouder"] = False

    bronhouder_pattern = r"[(​B)|(B)]"
    df_bron_kvk.loc[
        df_bron_kvk["KVK-nummer"].str.contains(bronhouder_pattern, regex=True),
        "Bronhouder",
    ] = True
    # clean up kvk
    df_bron_kvk["KVK-nummer"] = (
        df_bron_kvk["KVK-nummer"]
        .str.replace(bronhouder_pattern, "", regex=True)
        .str.strip()
    )

    # remove leading and trailing whitespace from all columns
    df_bron_kvk = df_bron_kvk.map(lambda x: x.strip() if isinstance(x, str) else x)

    # make kvk index
    df_bron_kvk = df_bron_kvk.set_index("KVK-nummer")

    return df_bron_kvk
