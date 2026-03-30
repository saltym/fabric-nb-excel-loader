import io
import re
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

spark = SparkSession.builder.getOrCreate()


def _make_delta_safe_colname(col: str) -> str:
    """
    Makes a column name Delta-compatible:
    - trim
    - replaces problematic characters (spaces, ,;{}()\\n\\t=) with '_'
    - reduces multiple '_' to a single one
    """
    if col is None:
        return col
    col = str(col)
    col = col.strip()
    col = re.sub(r"[ ,;{}()\n\t=]", "_", col)
    col = re.sub(r"_+", "_", col)
    return col


def _excel_col_to_index(col_ref: str) -> int:
    """
    Converts an Excel column reference like "A", "C", "AA", "CC" into a 0-based index.
    A -> 0, B -> 1, ..., Z -> 25, AA -> 26, etc.
    """
    col_ref = col_ref.strip().upper()
    result = 0
    for ch in col_ref:
        if not ("A" <= ch <= "Z"):
            raise ValueError(f"Invalid Excel column: {col_ref}")
        result = result * 26 + (ord(ch) - ord("A") + 1)
    return result - 1  # 0-based index


def _parse_usecols_to_indices(usecols, df_columns) -> list[int]:
    """
    Interprets usecols (e.g. "A:C", "A,B,D", ["A", "C"])
    and returns a sorted list of 0-based column indices,
    limited to the number of columns actually present in df.
    """
    n_cols = len(df_columns)

    if usecols is None:
        indices = list(range(n_cols))

    elif isinstance(usecols, str):
        usecols_str = usecols.replace(" ", "")
        # Range like "A:C" or "A:CC"
        if ":" in usecols_str:
            start_ref, end_ref = usecols_str.split(":", 1)
            start_idx = _excel_col_to_index(start_ref)
            end_idx = _excel_col_to_index(end_ref)
            if start_idx > end_idx:
                start_idx, end_idx = end_idx, start_idx
            indices = list(range(start_idx, end_idx + 1))
        else:
            # Comma-separated single columns, e.g. "A,B,D"
            parts = usecols_str.split(",")
            indices = [_excel_col_to_index(p) for p in parts]

    elif isinstance(usecols, (list, tuple)):
        # List of letters, e.g. ["A", "C", "F"]
        indices = [_excel_col_to_index(str(c)) for c in usecols]

    else:
        indices = list(range(n_cols))

    # Limit to existing columns
    indices = sorted(i for i in indices if 0 <= i < n_cols)
    return indices


def _load_excel_range_for_files(file_rows, sheet_name, usecols) -> pd.DataFrame:
    """
    Reads all Excel files (binaryFile rows with path, content, modificationTime),
    slices the desired columns (usecols) and returns a concatenated
    Pandas DataFrame.

    Meta columns:
      - source_file
      - file_modified_ts
    """
    all_frames: list[pd.DataFrame] = []

    excel_rows = [
        row for row in file_rows
        if row.path.lower().endswith((".xlsx", ".xls", ".xlsm"))
    ]

    file_names = [row.path.split("/")[-1] for row in excel_rows]
    # print(f"Excel loader – found Excel files (batch): {len(file_names)}")
    if file_names:
        print("  Files:", ", ".join(sorted(set(file_names))))

    for row in excel_rows:
        path = row.path
        content = row.content
        file_name = path.split("/")[-1]
        modification_time = getattr(row, "modificationTime", None)

        try:
            # read the whole sheet (WITHOUT usecols)
            if sheet_name is None or str(sheet_name).strip() == "":
                xls = pd.ExcelFile(io.BytesIO(content))
                first_sheet = xls.sheet_names[0]
                df = pd.read_excel(xls, sheet_name=first_sheet)
            else:
                df = pd.read_excel(
                    io.BytesIO(content),
                    sheet_name=sheet_name
                )
        except Exception as e:
            print(f"Error while reading {file_name}: {e}")
            continue

        if df.empty:
            continue

        # translate usecols into column indices and slice df accordingly
        try:
            col_indices = _parse_usecols_to_indices(usecols, df.columns)
        except Exception as e:
            print(f"[WARN] {file_name} – usecols={usecols} could not be interpreted ({e}). File will be skipped.")
            continue

        if not col_indices:
            print(f"[WARN] {file_name} – usecols={usecols} resulted in no valid columns. File will be skipped.")
            continue

        df = df.iloc[:, col_indices]

        # append meta columns (with new names!)
        df["source_file"] = file_name
        if modification_time is not None:
            df["file_modified_ts"] = modification_time
        else:
            df["file_modified_ts"] = pd.NaT

        all_frames.append(df)

    if not all_frames:
        print("Excel loader – no valid DataFrames found (batch).")
        return pd.DataFrame()

    result = pd.concat(all_frames, ignore_index=True)
    return result


def _add_generic_column_names(pdf: pd.DataFrame) -> pd.DataFrame:
    """
    Assigns generic column names column_0, column_1, ...
    for all 'normal' columns and keeps the meta columns
    source_file and file_modified_ts with their names.
    """
    cols = list(pdf.columns)

    meta_cols = ["source_file", "file_modified_ts"]
    normal_cols = [c for c in cols if c not in meta_cols]

    # new order: normal columns (will be generic) + meta columns
    new_order = normal_cols + [c for c in meta_cols if c in cols]
    pdf = pdf[new_order]

    generic_names = [f"column_{i}" for i in range(len(normal_cols))]
    new_cols = generic_names + [c for c in meta_cols if c in cols]

    pdf.columns = new_cols
    return pdf


def _list_excel_files_with_meta(folder_rel: str):
    """
    Returns a DataFrame with (path, file_name, modificationTime)
    for all Excel files in folder_rel.
    """
    files_df = (
        spark.read.format("binaryFile")
        .load(folder_rel + "/*")
        .select("path", "modificationTime")
    )

    excel_files_df = files_df.filter(
        F.lower(F.col("path")).rlike(r".*\.(xlsx|xls|xlsm)$")
    )

    if excel_files_df.rdd.isEmpty():
        return None

    excel_files_with_name = excel_files_df.withColumn(
        "file_name",
        F.element_at(F.split(F.col("path"), "/"), -1)
    )

    return excel_files_with_name


def load_single_excel(
    file_path: str,
    sheet_name: str | None,
    usecols: str | list,
    target_table: str,
    mode: str = "full"  # "full", "append" or "incremental"
) -> bool:
    """
    Loads a specific Excel file via a Lakehouse shortcut, reads the given sheet
    with column range and writes it to a Lakehouse table.

    mode:
      - "full":     Drop table and fully recreate it
      - "append":   Simply append data (or create table if it does not exist)
      - "incremental":
            * If table does not exist -> FULL load
            * If table exists:
                - If file_modified_ts is identical to existing value -> do nothing
                - If file_modified_ts differs -> FULL reload of the table

    Return value:
      - True  -> table was written/overwritten
      - False -> nothing was changed (e.g. incremental & file unchanged)
    """
    mode = mode.lower()
    if mode not in ("full", "append", "incremental"):
        raise ValueError(f"Unsupported mode '{mode}'. Use 'full', 'append', or 'incremental'.")

    print(f"Excel range loader (SINGLE) – LOAD for file '{file_path}' (mode={mode}).")

    def _table_exists(name: str) -> bool:
        try:
            _ = spark.table(name).limit(1).collect()
            return True
        except AnalysisException:
            return False

    # Helper: normalize Pandas DF (NaN → None, NO astype(str))
    def _normalize_pandas(df: pd.DataFrame) -> pd.DataFrame:
        df = _add_generic_column_names(df)
        # real NaNs -> None, strings stay as they are
        df = df.where(pd.notna(df), None)
        return df

    # Helper: normalize Spark DF ("nan"/"None" as text -> NULL)
    def _normalize_spark(df):
        for c in df.columns:
            df = df.withColumn(
                c,
                F.when(
                    (F.col(c) == "nan") | (F.col(c) == "None"),
                    None
                ).otherwise(F.col(c))
            )
        return df

    did_write = False

    # ---------- MODE: FULL / APPEND ----------
    if mode in ("full", "append"):
        files_df = (
            spark.read.format("binaryFile")
            .load(file_path)
            .select("path", "modificationTime", "content")
        )

        if files_df.rdd.isEmpty():
            print(f"[{file_path}] – file not found or not readable.")
            return False

        row = files_df.first()
        file_rows = [row]

        combined_pd = _load_excel_range_for_files(
            file_rows=file_rows,
            sheet_name=sheet_name,
            usecols=usecols
        )

        if combined_pd.empty:
            print(
                "Excel range loader (SINGLE) – no data found, "
                "table will not be written."
            )
            return False

        combined_pd = _normalize_pandas(combined_pd)

        spark_df = spark.createDataFrame(combined_pd)

        # cast all columns to string, NULL stays NULL
        for c in spark_df.columns:
            spark_df = spark_df.withColumn(c, F.col(c).cast("string"))

        # text "nan"/"None" -> NULL
        spark_df = _normalize_spark(spark_df)

        row_count = spark_df.count()
        print(
            f"Excel range loader (SINGLE) – DataFrame with {row_count} rows, "
            f"will be written to {target_table} (mode={mode})."
        )

        if mode == "full":
            spark.sql(f"DROP TABLE IF EXISTS {target_table}")
            spark_df.write.mode("overwrite").saveAsTable(target_table)
            print(f"Excel range loader (SINGLE) – FULL: written to {target_table}")
            did_write = True

        else:  # append
            table_exists = _table_exists(target_table)

            if not table_exists:
                print(
                    f"Excel range loader (SINGLE) – APPEND: table {target_table} "
                    f"does not exist, it will be created."
                )
                spark_df.write.mode("overwrite").saveAsTable(target_table)
            else:
                spark_df.write.mode("append").saveAsTable(target_table)
            print(f"Excel range loader (SINGLE) – APPEND: data appended to {target_table}.")
            did_write = True

        if did_write:
            spark.table(target_table).show(0, truncate=False)
        return did_write

    # ---------- MODE: INCREMENTAL ----------
    # 1) Read only file metadata
    meta_df = (
        spark.read.format("binaryFile")
        .load(file_path)
        .select("path", "modificationTime")
    )

    if meta_df.rdd.isEmpty():
        print(f"[{file_path}] – file not found or not readable.")
        return False

    meta_row = meta_df.first()
    current_modified_ts = meta_row["modificationTime"]

    import ntpath, posixpath
    raw_path = meta_row["path"]
    file_name = ntpath.basename(raw_path) if "\\" in raw_path else posixpath.basename(raw_path)
    current_source_file = file_name

    print(
        f"INCREMENTAL (SINGLE) – current file: {current_source_file} "
        f"with modificationTime={current_modified_ts}"
    )

    table_exists = _table_exists(target_table)

    if not table_exists:
        print(
            f"Excel range loader (SINGLE) – INCREMENTAL: table {target_table} "
            f"does not exist yet, it will be created (FULL LOAD)."
        )
        need_full_reload = True
    else:
        target_df = spark.table(target_table)

        existing_meta_df = (
            target_df
            .filter(F.col("source_file") == current_source_file)
            .select("source_file", "file_modified_ts")
            .distinct()
        )

        existing_meta = existing_meta_df.collect()

        if not existing_meta:
            print(
                "INCREMENTAL (SINGLE) – file is new in the table, "
                "a FULL reload will be performed."
            )
            need_full_reload = True
            existing_modified_ts = None
        else:
            existing_modified_ts = existing_meta[0]["file_modified_ts"]
            print(
                f"INCREMENTAL (SINGLE) – existing file_modified_ts={existing_modified_ts}"
            )
            if str(existing_modified_ts) == str(current_modified_ts):
                print(
                    "INCREMENTAL (SINGLE) – file has not changed, "
                    "nothing will be reloaded."
                )
                return False
            else:
                print(
                    "INCREMENTAL (SINGLE) – file has changed, "
                    "a FULL reload will be performed."
                )
                need_full_reload = True

    if not need_full_reload:
        return False

    # 2) If full reload is needed: actually read the file now
    files_df = (
        spark.read.format("binaryFile")
        .load(file_path)
        .select("path", "modificationTime", "content")
    )

    if files_df.rdd.isEmpty():
        print(f"[{file_path}] – file not found or not readable (during FULL reload).")
        return False

    row = files_df.first()
    file_rows = [row]

    combined_pd = _load_excel_range_for_files(
        file_rows=file_rows,
        sheet_name=sheet_name,
        usecols=usecols
    )

    if combined_pd.empty:
        print(
            "Excel range loader (SINGLE) – no data found, "
            "table will not be written."
        )
        return False

    combined_pd = _normalize_pandas(combined_pd)

    spark_df = spark.createDataFrame(combined_pd)

    for c in spark_df.columns:
        spark_df = spark_df.withColumn(c, F.col(c).cast("string"))

    spark_df = _normalize_spark(spark_df)

    spark_df.write.mode("overwrite").saveAsTable(target_table)
    print(
        f"Excel range loader (SINGLE) – INCREMENTAL: FULL reload written to {target_table}."
    )
    did_write = True

    if did_write:
        spark.table(target_table).show(0, truncate=False)

    return did_write
