from copy import deepcopy

import geopandas as gpd
import numpy as np
import pandas as pd
from matplotlib.axes import Axes

from nadag_python.utils import normalize_columns, normalize_depth_rock_quality

from .data_models import (
    FIELD,
    GrundigMethodDataFrame,
    GrundigSampleDataFrame,
    MethodDataDataFrame,
    MethodDataFrame,
    MethodsConfig,
    NadagData,
    SampleDataFrame,
    SamplesConfig,
)
from .logging import get_module_logger
from .types import GeoDataFrameType

logger = get_module_logger(__name__)


########################################################################################################################
##### functions for methods (soundings)
########################################################################################################################


def add_empty_soundings(investigations, soundings_info) -> pd.DataFrame:
    """
    Adds empty soundings to the soundings_info DataFrame for investigations that do not have any method data.
    The function identifies investigations that do not have any method data by checking for the presence of method
    keys in the investigations DataFrame. For each investigation that does not have method data,
    it creates a new row in the soundings_info DataFrame with the appropriate fields filled in,
    including a dummy method_id and method_type to indicate that it is an empty sounding.
    The resulting DataFrame is then concatenated with the original soundings_info DataFrame and returned as output.

        Args:
        investigations (pd.DataFrame): The DataFrame containing investigation data, including method keys.
        soundings_info (pd.DataFrame): The DataFrame containing soundings information to which empty
                                        soundings will be added.
        Returns:
            pd.DataFrame: The updated soundings_info DataFrame with empty soundings added.
    """

    method_keys = [xx.metode_key for xx in FIELD.methods] + [FIELD.sample.metode_key]
    is_empty_sounding_field = MethodDataFrame.is_empty_sounding.name

    if soundings_info is None:
        soundings_info = pd.DataFrame()
    else:
        soundings_info = soundings_info.copy()

    if is_empty_sounding_field not in soundings_info.columns:
        soundings_info[is_empty_sounding_field] = False
    else:
        soundings_info[is_empty_sounding_field] = soundings_info[is_empty_sounding_field].fillna(False).astype(bool)

    investigations_with_no_data = investigations[
        ~investigations.apply(
            lambda row: any([(method_key in row and pd.notna(row[method_key])) for method_key in method_keys]),
            axis=1,
        )
    ]

    valid_methods = tuple(MethodsConfig.SOUNDINGS_FILTER)
    investigation_method_field = MethodDataFrame.method_type_nadag.value
    investigations_with_no_data = investigations_with_no_data.query(f"{investigation_method_field} in {valid_methods}")

    if investigations_with_no_data.empty:
        return soundings_info
    empty_methods_df = pd.DataFrame(
        [
            row_data
            for _, xx in investigations_with_no_data.iterrows()
            if (
                row_data := {
                    MethodDataFrame.method_id.value: xx.get(FIELD.id_field, "")
                    + "_"
                    + str(xx.get(MethodDataFrame.method_type_nadag.value, "")),
                    MethodDataFrame.gbhu_id.value: xx.get(FIELD.id_field),
                    MethodDataFrame.depth_to_rock.value: xx.get(MethodDataFrame.depth_to_rock.value),
                    MethodDataFrame.depth_to_rock_quality.value: normalize_depth_rock_quality(
                        xx.get(MethodDataFrame.depth_to_rock_quality.value)
                    ),
                    MethodDataFrame.method_type.value: MethodsConfig.GEOTEKNISKMETODE_TO_METHOD_TYPE_MAPPER.get(
                        xx.get(MethodDataFrame.method_type_nadag.value)
                    ),
                    is_empty_sounding_field: True,
                }
            )
            is not None
            and row_data.get(MethodDataFrame.gbhu_id.value) is not None
        ]
    )

    if not empty_methods_df.empty:
        if soundings_info is None or soundings_info.empty:
            empty_methods_df = empty_methods_df.astype(
                {col: soundings_info[col].dtype for col in empty_methods_df.columns if col in soundings_info.columns},
                errors="ignore",
            )
        soundings_info_out = pd.concat([empty_methods_df, soundings_info], ignore_index=True).reset_index(drop=True)
        logger.debug(f"Added {len(empty_methods_df)} empty soundings to soundings_info.")
    else:
        soundings_info_out = soundings_info.copy()
    return soundings_info_out


def postprocess_methods_data_and_info(
    methods_info_in: dict[str, pd.DataFrame],
    methods_data_in: dict[str, pd.DataFrame],
    investigations: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Post-processes the soundings data and info DataFrames to ensure correct data types and structure.

    Args:
        methods_info_in (dict[str, pd.DataFrame]): The raw soundings info fetched from the API.
        methods_data_in (dict[str, pd.DataFrame]): The raw soundings data fetched from the API.
        investigations (pd.DataFrame, optional): Investigation data used to include location IDs in cleanup logs.

    Returns:
        tuple[pd.DataFrame, pd.DataFrame]: A tuple containing the post-processed soundings data and info DataFrames.
    """

    soundings_data = deepcopy(methods_data_in)
    soundings_info = deepcopy(methods_info_in)

    new_data = []
    new_info = []
    for method in FIELD.methods:
        method_type = method.name
        method_nadag_id = method.id_ref

        logger.debug(f"Processing method type: {method_type} with nadag_id: {method_nadag_id}")

        method_data = soundings_data.get(method_type)
        method_info = soundings_info.get(method_type)

        if method_info is None:
            logger.debug(f"No method info found for type: {method_type}")
            continue

        method_info[MethodDataFrame.method_id.name] = method_info[FIELD.id_field]
        method_info[MethodDataFrame.gbhu_id.name] = method_info[FIELD.gbu_id]
        method_info[MethodDataFrame.method_type.name] = method_type
        method_info = method_info.drop(
            columns=[
                FIELD.id_field,
                FIELD.gbu_ref,
                FIELD.get_method_by_type(method_type).observasjon,
            ]
        )

        if method_data is None:
            logger.debug(f"No method data found for type: {method_type}")
            continue
        method_data[MethodDataFrame.method_type.name] = method_type
        if method_nadag_id not in method_data.columns:
            logger.debug(f"Method data does not contain nadag_id: {method_nadag_id} for type: {method_type}")
            continue

        method_data[MethodDataFrame.method_id.name] = method_data[method_nadag_id.replace("href", "title")]

        method_data = method_data.drop(columns=[method_nadag_id, FIELD.get_method_by_type(method_type).api_name])

        if method_type == FIELD.cpt.name:
            cpt_info_dict = method_info[MethodsConfig.CPT_INFO_COLUMNS].to_dict(orient="records")
            method_info[MethodDataFrame.cpt_info.name] = cpt_info_dict
            method_info = method_info.drop(columns=MethodsConfig.CPT_INFO_COLUMNS)

        # TODO: check if we need to always normalize, or maybe do it in other places due to Nadag naming inconsistencies across method types
        method_data_normalized = normalize_columns(
            df=method_data,
            canonical_columns=MethodDataDataFrame.nadag_fields(),
        )

        if method_type == FIELD.tot.name:
            method_data_normalized = drop_duplicate_tot_method_data(
                method_data_normalized,
                method_info=method_info,
                investigations=investigations,
            )

        new_data.append(method_data_normalized)
        new_info.append(method_info)

    if len(new_data) == 0:
        logger.warning("No method data found for any method type. Returning empty DataFrames.")
        new_data_df = pd.DataFrame()
    else:
        new_data_df = pd.concat(new_data, ignore_index=True).reset_index(drop=True)

    if len(new_info) == 0:
        logger.warning("No method info found for any method type. Returning empty DataFrames.")
        new_info_df = pd.DataFrame()
    else:
        new_info_df = pd.concat(new_info, ignore_index=True).reset_index(drop=True)

    return new_info_df, new_data_df


def drop_duplicate_tot_method_data(
    method_data: pd.DataFrame,
    method_info: pd.DataFrame | None = None,
    investigations: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Drop exact duplicate TOT observation rows within each method.

    NADAG can return complete duplicated total sounding (TOT) series from the API itself. We treat TOT rows with the
    same method ID and the same primary observed values as duplicated observations, not as separate measurements. This
    cleanup is intentionally scoped to TOT data and logs every deletion so it is visible if rows are removed.
    """
    if method_data.empty or MethodDataDataFrame.depth.value not in method_data.columns:
        return method_data

    work_data = method_data.reset_index(drop=True)
    method_type_col = MethodDataFrame.method_type.name
    tot_data = work_data
    if method_type_col in work_data.columns:
        tot_data = work_data.loc[work_data[method_type_col] == FIELD.tot.name]
        if tot_data.empty:
            return method_data

    method_id_col = MethodDataFrame.method_id.name
    if method_id_col not in tot_data.columns:
        return method_data

    data_columns = [
        MethodDataDataFrame.depth.value,
        MethodDataDataFrame.penetration_force.value,
        MethodDataDataFrame.penetration_time.value,
        MethodDataDataFrame.comment_code.value,
        MethodDataDataFrame.comment.value,
    ]
    deduplicate_columns = [method_id_col, *[col for col in data_columns if col in tot_data.columns]]
    if method_type_col in tot_data.columns:
        deduplicate_columns.insert(1, method_type_col)

    duplicated_mask = pd.Series(False, index=work_data.index)
    location_ids = _get_method_location_ids(method_info, investigations)

    for method_id, method_group in tot_data.groupby(method_id_col, sort=False, dropna=False):
        group_duplicated = method_group.duplicated(subset=deduplicate_columns, keep="first")
        removed_count = int(group_duplicated.sum())
        if removed_count == 0:
            continue

        original_count = len(method_group)
        cleaned_count = original_count - removed_count
        duplicated_mask.loc[method_group.index] = group_duplicated
        logger.warning(
            "Dropped duplicate TOT method data rows: "
            f"location_id={location_ids.get(method_id)}, "
            f"method_id={method_id}, "
            f"method_type={FIELD.tot.name}, "
            f"original_row_count={original_count}, "
            f"cleaned_row_count={cleaned_count}, "
            f"removed_row_count={removed_count}, "
            f"deduplicate_columns={deduplicate_columns}"
        )

    if not duplicated_mask.any():
        return method_data

    return work_data.loc[~duplicated_mask].reset_index(drop=True)


def _get_method_location_ids(
    method_info: pd.DataFrame | None,
    investigations: pd.DataFrame | None,
) -> dict[object, object]:
    if method_info is None or method_info.empty or MethodDataFrame.method_id.name not in method_info.columns:
        return {}

    gbhu_to_location = {}
    location_id_col = MethodDataFrame.location_id.value
    if (
        investigations is not None
        and not investigations.empty
        and FIELD.id_field in investigations.columns
        and location_id_col in investigations.columns
    ):
        gbhu_to_location = (
            investigations[[FIELD.id_field, location_id_col]]
            .drop_duplicates(subset=[FIELD.id_field])
            .set_index(FIELD.id_field)[location_id_col]
            .to_dict()
        )

    if FIELD.model_gbhu_id not in method_info.columns:
        return {method_id: None for method_id in method_info[MethodDataFrame.method_id.name].drop_duplicates()}

    return {
        row[MethodDataFrame.method_id.name]: gbhu_to_location.get(row[FIELD.model_gbhu_id])
        for _, row in method_info[[MethodDataFrame.method_id.name, FIELD.model_gbhu_id]].drop_duplicates().iterrows()
    }


def create_flagged_column(
    df: pd.DataFrame,
    col_start_bool_series: pd.Series,
    col_end_bool_series: pd.Series,
) -> pd.Series:
    """
    Creates a boolean column that indicates active intervals based on start and end boolean series.
    The function iterates through the DataFrame index and updates the active state based on the start and end boolean series.
    When a start flag is encountered, the active state is set to True, and when an end flag is encountered, the active state is set to False.
    The resulting active state is stored in a new column that indicates whether the interval is active at each index.

    Args:
        df (pd.DataFrame): The input DataFrame for which the flagged column is to be created.
        col_start_bool_series (pd.Series): A boolean Series indicating the start of intervals.
        col_end_bool_series (pd.Series): A boolean Series indicating the end of intervals.

    Returns:
        pd.Series: A boolean Series indicating the active state of intervals based on the start and end flags.
    """
    n = len(df)
    if n == 0:
        return pd.Series([False] * n, index=df.index, dtype=bool)

    active_state_col = pd.Series(False, index=df.index, dtype=bool)
    current_is_active = False

    for i in df.index:
        if col_end_bool_series.loc[i]:
            current_is_active = False
        elif col_start_bool_series.loc[i]:
            current_is_active = True

        active_state_col.loc[i] = current_is_active

    return active_state_col


def create_intervals_from_comments(input_df: pd.DataFrame) -> pd.DataFrame:
    """
    Creates boolean columns for hammering, increased rotation rate, and flushing based on the comment codes in the input DataFrame.
    The function checks for the presence of a "comment_code" column in the input DataFrame.
    If it exists, it processes the comment codes to identify specific events (hammering, increased rotation rate, flushing) based on predefined flag codes from the MethodsConfig.
    It then creates boolean columns for each event type and also creates interval columns that indicate when these events are active based on start and end flags.

    Args:
        input_df (pd.DataFrame): The input DataFrame containing a "comment_code" column and optional start/end flag columns for each event type.

    Returns:
        pd.DataFrame: A DataFrame containing boolean columns for each event type and their corresponding intervals.
    """
    df = input_df.copy()

    flag_codes_config = MethodsConfig.NADAG_FLAG_CODES

    interval_types = ["hammering", "increased_rotation_rate", "flushing"]

    if "comment_code" not in df.columns:
        logger.debug(
            f"Column 'comment_code' not found in DataFrame. Returning False '{'/'.join(interval_types)}' columns."
        )
        default_false_series = pd.Series(False, index=df.index, dtype=bool)
        return pd.DataFrame(dict.fromkeys(interval_types, default_false_series))

    def format_comment_value(value):
        if pd.isna(value):
            return ""
        if isinstance(value, (int, float)):
            return str(int(value))
        return str(value)

    df["comment_code_str"] = df["comment_code"].apply(format_comment_value)

    for event_col_name, target_codes in flag_codes_config.items():
        if not isinstance(target_codes, list):
            df[event_col_name] = pd.Series(False, index=df.index, dtype=bool)
            logger.debug(f"Column '{event_col_name}' in flag_codes_config is not a list. Setting to False.")
            continue

        str_target_codes = [str(tc) for tc in target_codes]
        df[event_col_name] = df["comment_code_str"].apply(
            lambda comment_str, _codes=str_target_codes: any(target_code in comment_str for target_code in _codes)
        )

    for base_col_name in interval_types:
        start_event_col_name = base_col_name + "_starts"
        end_event_col_name = base_col_name + "_ends"

        if start_event_col_name not in df.columns:
            df[start_event_col_name] = pd.Series(False, index=df.index, dtype=bool)
        if end_event_col_name not in df.columns:
            df[end_event_col_name] = pd.Series(False, index=df.index, dtype=bool)

        df[base_col_name] = create_flagged_column(df, df[start_event_col_name], df[end_event_col_name])

    return df[interval_types]


########################################################################################################################
##### functions for samples  (TODO: try to be consistent with the naming of the methods)
########################################################################################################################


def merge_sample_dataframes(
    sample_series: GeoDataFrameType,
    sample_data: GeoDataFrameType,
) -> GeoDataFrameType:
    """
    Merges sample series and sample data into a single DataFrame.
    The function takes two DataFrames as input: one containing sample series information and another containing sample data.
    It identifies the common identifier field between the two DataFrames and performs a left merge based on this identifier.
    After merging, it drops any duplicate columns that may have been created during the merge process and resets the index of the resulting DataFrame before returning it.

    Args:
        sample_series (GeoDataFrameType): A DataFrame containing sample series information, including identifiers and geometries.

    Returns:
        GeoDataFrameType: A merged DataFrame that combines the sample series and sample data based on the common identifier, with duplicate columns removed and index reset.        GeoDataFrameType: A merged DataFrame that combines the sample series and sample data based on the common identifier, with duplicate columns removed and index reset.

    """

    id_field = FIELD.sample.serie_id

    data_to_series_id = FIELD.sample.serie_id_ref

    sample_data[id_field] = sample_data[data_to_series_id]

    merged_samples = pd.merge(sample_series, sample_data, on=id_field, how="left", suffixes=("", "_drop"))
    columns_to_drop = [col for col in merged_samples.columns if col.endswith("_drop")]
    merged_samples = merged_samples.drop(columns=columns_to_drop).reset_index(drop=True)
    return merged_samples


def get_samples_dataframe(
    nadag_data: NadagData,
    aggregate: bool = True,
) -> GeoDataFrameType:
    """
    Post-processes the samples DataFrame to ensure correct data types and structure.
    The function takes the raw samples data from the NadagData object and performs several operations to prepare it for analysis and visualization.
    It first creates a copy of the test series data and the locations data from the NadagData object.
    It then merges these two DataFrames based on the location identifier to combine the sample data with the corresponding location information.
    After merging, it renames the columns according to a predefined column mapper and drops any columns that are not part of the expected fields for the sample data.
    The function also calculates the depth of each sample using a helper function and adds this information as a new column.
    If the aggregate flag is set to True, it further aggregates the samples based on a specified identifier field using a custom aggregation function.
    Finally, it converts the resulting DataFrame into a GeoDataFrame with the appropriate coordinate reference system and returns it.

    Args:
        nadag_data (NadagData): The input data containing raw samples and location information.
        aggregate (bool): A flag indicating whether to aggregate the samples based on a specified identifier field. Default is True.

    Returns:
        GeoDataFrameType: A post-processed GeoDataFrame containing the sample data with correct data types, structure, and optional aggregation applied.
    """
    df = nadag_data.test_series_data.copy()
    locs = nadag_data.locations.copy()
    locs[SampleDataFrame.location_id.name] = locs[FIELD.id_field]

    if SampleDataFrame.layer_composition_full.value in df.columns:
        df[SampleDataFrame.layer_composition.name] = df[SampleDataFrame.layer_composition_full.value]
    else:
        logger.warning(f"did not find {SampleDataFrame.layer_composition_full.value} in columns: {df.columns}")
        df[SampleDataFrame.layer_composition.name] = np.nan

    merged = pd.merge(
        df,
        locs,
        on=SampleDataFrame.location_id.name,
        how="left",
    )

    column_mapper = SampleDataFrame.column_mapper()
    cols_to_drop = [col for col in merged.columns if col not in SampleDataFrame.fields()]

    merged = merged.rename(columns=column_mapper).drop(columns=cols_to_drop, errors="ignore").reset_index(drop=True)
    merged[SampleDataFrame.depth.name] = merged.apply(get_sample_depth, axis=1)
    # Keep z as a legacy alias for downstream consumers.
    merged[FIELD.z] = merged[SampleDataFrame.location_elevation.name]
    if aggregate:
        merged = aggregate_samples(merged, id_field=SampleDataFrame.method_id.name)
    merged = gpd.GeoDataFrame(merged, crs=locs.crs)
    return merged


def aggregate_samples(
    samples_gdf: gpd.GeoDataFrame | pd.DataFrame,
    id_field: str = SampleDataFrame.method_id.name,
) -> GeoDataFrameType:
    """
    Aggregates the samples based on a specified identifier field using custom aggregation functions for each column.
    The function takes a GeoDataFrame containing sample data and an identifier field to group by.
    It defines custom aggregation functions for specific columns, such as calculating the mean for numeric columns and applying a custom function for classification columns.
    For columns that do not have a specified aggregation function, it uses a default function that takes
    the first value from the group.
    The function then applies the aggregation functions to the grouped data and returns the resulting aggregated GeoDataFrame.

    Args:
        samples_gdf (gpd.GeoDataFrame | pd.DataFrame): The input GeoDataFrame containing sample data to be aggregated.
        id_field (str): The name of the column to group by for aggregation. Default is SampleDataFrame.method_id.name.

    Returns:
        GeoDataFrameType: An aggregated GeoDataFrame containing the sample data grouped by the specified identifier field, with custom aggregation applied to each column.
    """

    def take_any(x):
        return x.iloc[0]

    def join_texts(x):
        # Filter out None, "nan", "none", and empty strings
        filtered_x = [
            item
            for item in x
            if item is not None and str(item).lower() not in ("nan", "none", "") and str(item).strip() != ""
        ]
        # Join with ' | ' if there are any values left, otherwise return "-"
        return " | ".join(filtered_x) if filtered_x else SamplesConfig.nothing_name

    def _clf_aggr(x):
        values = x.astype(str).unique()
        if all(vv in ("nan", "none") for vv in values):
            return SamplesConfig.nothing_name
        else:
            for xx in values:
                if any(kwd in str(xx).lower() for kwd in SamplesConfig.BRITTLE_KEYWORDS):
                    return SamplesConfig.brittle_name
            return SamplesConfig.other_name

    default_agg_func = take_any

    agg_funcs = {
        SampleDataFrame.water_content.name: "mean",
        SampleDataFrame.layer_composition.name: _clf_aggr,
        SampleDataFrame.layer_composition_full.name: join_texts,
        SampleDataFrame.liquid_limit.name: "mean",
        SampleDataFrame.plastic_limit.name: "mean",
        SampleDataFrame.strength_undisturbed.name: "min",
        SampleDataFrame.strength_undrained.name: "min",
        SampleDataFrame.strength_remoulded.name: "min",
        SampleDataFrame.unit_weight.name: "mean",
        SampleDataFrame.organic_matter.name: "mean",
        SampleDataFrame.axial_deformation.name: "mean",
        SampleDataFrame.depth_base.name: "max",
        SampleDataFrame.depth_top.name: "min",
    }

    # Crear un diccionario de funciones de agregación que incluya la función por defecto
    agg_funcs_with_default = {col: agg_funcs.get(col, default_agg_func) for col in samples_gdf.columns}
    samples = samples_gdf.groupby(id_field, as_index=False).agg(agg_funcs_with_default)

    return samples


def get_sample_depth(sample: pd.Series) -> float:
    """
    Calculates the depth of a sample based on its top and base depth values. The function handles various cases to determine the appropriate depth value, including cases where one of the depth values is missing or when the top and base depths are equal. If both depth values are present and valid, it calculates the average of the two depths to determine the final depth value for the sample.

    Args:
        sample (pd.Series): A Series representing a sample, containing the depth_top and depth_base values.

    Returns:
        float: The calculated depth value for the sample based on the provided depth_top and depth_base values, following the defined logic for handling different cases of missing or equal depth values.

    """
    if (
        (
            (sample[SampleDataFrame.depth_top.name] > sample[SampleDataFrame.depth_base.name])
            and (sample[SampleDataFrame.depth_base.name] == 0)
        )
        or (pd.isna(sample[SampleDataFrame.depth_base.name]) and not pd.isna(sample[SampleDataFrame.depth_top.name]))
        or sample[SampleDataFrame.depth_top.name] == sample[SampleDataFrame.depth_base.name]
    ):
        depth = sample[SampleDataFrame.depth_top.name]
    else:
        try:
            depth = (sample[SampleDataFrame.depth_top.name] + sample[SampleDataFrame.depth_base.name]) / 2
        except TypeError:
            depth = np.nan
    return depth


#########################################################################################################################
##### functions for export to a structured, simplified GeoDataFrame (NVE's Grundig / Field Manager-like structure)
#########################################################################################################################


def export_samples_to_gdf(nadag_data: NadagData) -> GeoDataFrameType:
    """
    Exports the samples data to a GeoDataFrame with the structure defined in GrundigSampleDataFrame.

    Args:
        nadag_data (NadagData): The input data containing raw samples and location information.

    Returns:
        GeoDataFrameType: A GeoDataFrame containing the sample data structured according to the fields

    """
    if nadag_data.test_series_aggregated is None or nadag_data.test_series_aggregated.empty:
        return gpd.GeoDataFrame(geometry=[])
    samples = nadag_data.test_series_aggregated.copy()
    samples = samples.rename(columns=GrundigSampleDataFrame.column_mapper())
    grundig_extra_fields = GrundigSampleDataFrame.extra_fields_values()
    for field, value in grundig_extra_fields.items():
        samples[field] = value

    samples[[FIELD.x, FIELD.y]] = samples.geometry.get_coordinates()
    samples[FIELD.z] = samples[SampleDataFrame.location_elevation.name]

    samples = samples.drop(columns=[col for col in samples.columns if col not in GrundigSampleDataFrame.fields()])
    samples = samples.set_crs(nadag_data.locations.crs)

    return samples


def export_methods_to_gdf(nadag_data: NadagData) -> GeoDataFrameType:
    """
    Exports the methods (soundings) data to a GeoDataFrame with the structure defined in GrundigMethodDataFrame.

    Args:
        nadag_data (NadagData): The input data containing raw soundings info and data.

    Returns:
        GeoDataFrameType: A GeoDataFrame containing the soundings data structured according to the fields defined in GrundigMethodDataFrame.

    """
    if nadag_data.methods_info is None or nadag_data.methods_info.empty:
        return gpd.GeoDataFrame(geometry=[])

    methods = gpd.GeoDataFrame(
        [
            nadag_data.query_method(method_id=mm)
            for mm in nadag_data.methods_info[MethodDataFrame.method_id.name].unique()
        ]
    )

    methods = methods.rename(columns=GrundigMethodDataFrame.column_mapper())

    grundig_extra_fields = GrundigMethodDataFrame.extra_fields_values()
    for field, value in grundig_extra_fields.items():
        methods[field] = value

    methods[[FIELD.x, FIELD.y]] = methods.geometry.get_coordinates()
    methods[FIELD.z] = methods[MethodDataFrame.elevation.name]

    # convert to method types ala Field Manager using the mapper from MethodsConfig
    methods[GrundigMethodDataFrame.method_type.name] = methods[MethodDataFrame.method_type_nadag.name].map(
        MethodsConfig.GEOTEKNISKMETODE_TO_METHOD_TYPE_MAPPER
    )

    # ----------------------------------------------------------------------------------------------
    # adding flagged columns for hammering, increased rotation rate and flushing based on comment codes for tot data
    def apply_intervals_if_tot(method_type, data):
        if method_type == FIELD.tot.name and data is not None and not data.empty:
            intervals = create_intervals_from_comments(data)
            return data.join(intervals.drop(columns=data.columns, errors="ignore"))
        return data

    methods[MethodDataFrame.data.name] = [
        apply_intervals_if_tot(row[MethodDataFrame.method_type.name], row[MethodDataFrame.data.name])
        for _, row in methods.iterrows()
    ]
    # ----------------------------------------------------------------------------------------------

    cols_to_drop = [col for col in methods.columns if col not in GrundigMethodDataFrame.fields()]
    methods = methods.drop(columns=cols_to_drop)
    methods = methods.fillna(np.nan)
    methods = methods.set_crs(nadag_data.locations.crs)

    return methods


def get_boreholes_and_samples(
    nadag_data: NadagData,
) -> tuple[GeoDataFrameType, GeoDataFrameType]:
    """
    Exports both methods (soundings) and samples data to GeoDataFrames with the structure defined in GrundigMethodDataFrame and GrundigSampleDataFrame, respectively.

    Args:
        nadag_data (NadagData): The input data containing raw soundings info, soundings data, samples and location information.

    Returns:
        tuple[GeoDataFrameType, GeoDataFrameType]: A tuple containing two GeoDataFrames: the first one with the soundings data structured according to GrundigMethodDataFrame, and the second one with the sample data structured according to GrundigSampleDataFrame.


    """
    boreholes_gdf = export_methods_to_gdf(nadag_data)
    samples_gdf = export_samples_to_gdf(nadag_data)
    return boreholes_gdf, samples_gdf


#########################################################################################################################
##### Plotting functions
#########################################################################################################################


def plot_nadag_data(
    nadag_data: NadagData,
    markersize_boreholes: int = 100,
    markersize_samples: int = 30,
    round_to: int = 100,
    percent_margin: float = 0.1,
) -> Axes:
    """
    Quick and simple plotting of boreholes and samples from nadag data. Mainly for quick visualization in notebooks.

    Args:
        nadag_data (NadagData): The input data containing raw soundings info, soundings data, samples and location information.
        markersize_boreholes (int): The marker size for plotting boreholes. Default is 100.
        markersize_samples (int): The marker size for plotting samples. Default is 30.
        round_to (int): The value to which the plot limits will be rounded. Default is 100.
        percent_margin (float): The percentage margin to add to the plot limits. Default is 0.1 (10%).

    Returns:
        Axes: The axes object containing the plot of boreholes and samples.

    """

    boreholes = nadag_data.investigations.copy()
    samples = nadag_data.test_series_aggregated.copy()

    xmin, xmax = (
        min(boreholes.geometry.x.min(), samples.geometry.x.min()),
        max(boreholes.geometry.x.max(), samples.geometry.x.max()),
    )
    ymin, ymax = (
        min(boreholes.geometry.y.min(), samples.geometry.y.min()),
        max(boreholes.geometry.y.max(), samples.geometry.y.max()),
    )

    x_margin = (xmax - xmin) * percent_margin
    y_margin = (ymax - ymin) * percent_margin
    xmin -= x_margin
    xmax += x_margin
    ymin -= y_margin
    ymax += y_margin

    xmin = (xmin // round_to) * round_to
    xmax = ((xmax // round_to) + 1) * round_to
    ymin = (ymin // round_to) * round_to
    ymax = ((ymax // round_to) + 1) * round_to

    boreholes["dummy"] = boreholes["geotekniskMetode"].map(MethodsConfig.GEOTEKNISKMETODE_TO_METHOD_TYPE_MAPPER)
    ax = boreholes.plot(column="dummy", markersize=markersize_boreholes, categorical=True, legend=True)
    samples.plot(ax=ax, color="black", markersize=markersize_samples, marker="x", label="Samples")
    ax.set_xlim(xmin, xmax)
    ax.set_ylim(ymin, ymax)
    # _ = ax.legend()
    return ax


#########################################################################################################################
##### Post processing of the depth to bedrock data
#########################################################################################################################


def _process_code(x: str | list | float | int | None) -> list[str]:
    """
    Helper function to process the comment_code field in the borehole data.
    It handles different data types and formats to extract the relevant codes as a list of strings.

    Args:
        x: The input value from the comment_code field, which can be of various types (string, list, numeric, or NaN).

    Returns:
        list: A list of strings representing the processed comment codes extracted from the input value.

    """
    if isinstance(x, str):
        return x.split(" ")
    elif isinstance(x, list):
        return [str(ii) for ii in x]
    elif pd.isna(x):
        return []
    elif isinstance(x, (int, float)):
        return [str(int(x))]
    else:
        return []


def nadag_find_comment_code(bh_data: pd.DataFrame, code: int) -> list[float]:
    """
    Find the depth of a specific comment code in the borehole data.
    Args:
        bh_data (pd.DataFrame): DataFrame containing borehole data with 'comment_code' and 'depth' columns.
        code (int): The comment code to search for.
    Returns:
        list: A list of floats representing the depths corresponding to the comment code, or an empty list if not found.
    """
    if (
        bh_data.empty
        or MethodDataDataFrame.comment_code.name not in bh_data
        or MethodDataDataFrame.depth.name not in bh_data
    ):
        return []
    depth_slice = bh_data[MethodDataDataFrame.comment_code.name].apply(_process_code).apply(lambda x: str(code) in x)
    if depth_slice.empty:
        return []
    else:
        depth = bh_data.loc[depth_slice, MethodDataDataFrame.depth.name]
        if depth is None or depth.empty:
            return []
        else:
            depth_list = depth.astype(float).values.tolist()
            if len(depth_list) == 0:
                return []
            else:
                return depth_list


def nadag_get_actual_depth_to_rock_dict(
    bh_data: pd.DataFrame,
) -> tuple[dict[str, float | None], dict[str, list[float]]]:
    """
    Determines the actual depth to rock based on the borehole data and specific comment codes related to rock conditions.
    The function checks for the presence of specific comment codes in the borehole data that indicate rock conditions,
    such as the presence of rock, interpreted rock, depth to rock, and whether the rock is more than 3 meters thick.
    It then calculates the actual depth to rock and its quality based on the depth of the rock code and the maximum
    depth of the borehole. The function returns a dictionary containing the actual depth to rock, its quality,
    and any other relevant comment codes found in the borehole data.

    Args:
        bh_data (pd.DataFrame): A DataFrame containing borehole data, including depth and comment codes.

    Returns:
        tuple: A tuple containing two dictionaries. The first dictionary contains the actual depth to rock, its quality,
               and other relevant comment codes found in the borehole data. The keys include 'actual_depth', 'actual_quality',
               and 'other_codes' which is itself a dictionary of specific comment codes related to rock conditions. The second
               dictionary contains the other relevant comment codes found in the borehole data.
    """
    nadag_rock_codes = MethodsConfig.NADAG_ROCK_STOP_CODES

    bh_depth = bh_data[MethodDataDataFrame.depth.name].max() if MethodDataDataFrame.depth.name in bh_data.columns else 0

    minimun_depth_in_rock_meters = 3

    depth_rock_code_list = nadag_find_comment_code(bh_data, int(nadag_rock_codes["rock_stop_code"]))

    if len(depth_rock_code_list) == 0:
        depth_rock_code = np.inf
    else:
        depth_rock_code = min(depth_rock_code_list)

    other_codes = {
        "intepreted_rock_code": nadag_find_comment_code(bh_data, int(nadag_rock_codes["intepreted_rock_code"])),
        "depth_to_rock_code": nadag_find_comment_code(bh_data, int(nadag_rock_codes["depth_to_rock_code"])),
        "rock_more_3_meters_code": nadag_find_comment_code(bh_data, int(nadag_rock_codes["rock_more_3_meters_code"])),
    }
    return_dict = {
        "actual_depth": None,
        "actual_quality": None,
    }

    if not pd.isna(depth_rock_code) and not pd.isna(bh_depth):
        if depth_rock_code > bh_depth:
            return_dict["actual_quality"] = None

        else:
            if round(bh_depth - depth_rock_code, 1) < minimun_depth_in_rock_meters:
                return_dict["actual_quality"] = 1.0  # antatt

            else:
                return_dict["actual_quality"] = 2.0  # påvist

            return_dict["actual_depth"] = depth_rock_code

    return return_dict, other_codes


def extract_method_ids_from_investigations(
    gdf: gpd.GeoDataFrame,
    method_columns: list[str] | None = None,
) -> gpd.GeoDataFrame:
    """
    Filters a GeoDataFrame to keep only rows with at least one non-null method column,
    extracts method IDs (title field) from nested list-of-dicts columns, and creates
    a new GeoDataFrame with one row per method ID.

    Args:
        gdf (gpd.GeoDataFrame): Input GeoDataFrame with method columns containing
                                lists of dictionaries with 'title' field.
        method_columns (list[str], optional): List of column names to extract method IDs from.
                                              Defaults to [FIELD.rp.metode_key, FIELD.tot.metode_key].

    Returns:
        gpd.GeoDataFrame: A new GeoDataFrame with columns 'method_id', 'location_id', and 'geometry',
                          containing one row per method ID found in the input.
    """
    if method_columns is None:
        method_columns = [FIELD.rp.metode_key, FIELD.tot.metode_key]

    # Filter rows where at least one method column is not null
    gdf_filtered = gdf.dropna(subset=method_columns, how="all").copy()

    if gdf_filtered.empty:
        logger.warning("No rows with method data found after filtering.")
        return gpd.GeoDataFrame(
            columns=[MethodDataFrame.method_id.name, MethodDataFrame.location_id.name, "geometry"], crs=gdf.crs
        )

    # Extract method IDs
    method_rows = []
    for _idx, row in gdf_filtered.iterrows():
        geometry = row.geometry
        location_id = row.get(MethodDataFrame.location_id.value)
        method_ids = []

        # Extract titles from each method column
        for col in method_columns:
            if pd.notna(row[col]) and isinstance(row[col], list):
                for method_dict in row[col]:
                    if isinstance(method_dict, dict) and "title" in method_dict:
                        method_ids.append(method_dict["title"])

        # Create one row per method_id
        for method_id in method_ids:
            method_rows.append(
                {
                    "geometry": geometry,
                    MethodDataFrame.method_id.name: method_id,
                    MethodDataFrame.location_id.name: location_id,
                }
            )

    if not method_rows:
        logger.warning("No method IDs extracted from the filtered GeoDataFrame.")
        return gpd.GeoDataFrame(
            columns=[MethodDataFrame.method_id.name, MethodDataFrame.location_id.name, "geometry"], crs=gdf.crs
        )

    # Create new GeoDataFrame
    result_gdf = gpd.GeoDataFrame(method_rows, crs=gdf.crs)
    logger.info(f"Extracted {len(result_gdf)} method IDs from {len(gdf_filtered)} investigations.")

    return result_gdf
