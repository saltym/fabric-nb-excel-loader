# Excel Range Loader (PySpark + Pandas)

This module loads data from **Excel files** into a **Lakehouse table** using **PySpark** and **Pandas**.  
It supports column selection, metadata columns, and different load modes.

---

## Prerequisites & Paths (SharePoint Shortcut)
- Supported file types: `.xlsx`, `.xls`, `.xlsm`
- The **SharePoint Shortcut must be created in the _default Lakehouse_**.
- The `file_path` passed to `load_single_excel` has to follow this pattern:
```text
Files/<Name of SharePoint Shortcut>/<Folder>/<File>
```
## Main Function

```python
load_single_excel(
    file_path: str,
    sheet_name: str | None,
    usecols: str | list,
    target_table: str,
    mode: str = "full"  # "full", "append", "incremental"
) -> bool
```

### What it does

1. Reads an Excel file via `spark.read.format("binaryFile")`.
2. Loads the given sheet with **Pandas**.
3. Selects columns using Excel-style references (`usecols`, e.g. `A:C`, `A,B,D`, `["A","C"]`).
4. Adds metadata columns:
   - `source_file` (file name)
   - `file_modified_ts` (modification time)
5. Converts to a Spark DataFrame:
   - generic data columns: `column_0`, `column_1`, ...
   - meta columns: `source_file`, `file_modified_ts`
   - all columns stored as `string`, `"nan"` / `"None"` â†’ `NULL`
6. Writes to the Lakehouse table `target_table`.

**Return value:**

- `True` > table was written/overwritten/appended  
- `False` > nothing changed (e.g. incremental & file unchanged)

---

## Modes

### `full`

- Drops `target_table` if it exists.  
- Writes a complete new version of the data.

### `append`

- If table does not exist it creates it (overwrite).  
- If table exists it appends rows.

### `incremental`

- Compares the current file's `modificationTime` with the stored `file_modified_ts`
  for the same `source_file` in `target_table`.
- If file is **new** or **changed** > full reload (overwrite table).  
- If file is **unchanged** > do nothing.

---

## Helper Functions (Overview)

- `_excel_col_to_index(col_ref)`  
  Excel column (`"A"`, `"AA"`) > 0-based index.

- `_parse_usecols_to_indices(usecols, df_columns)`  
  Interprets `usecols` (`"A:C"`, `"A,B,D"`, `["A","C"]`) > list of indices.

- `_load_excel_range_for_files(file_rows, sheet_name, usecols)`  
  Reads Excel content from `binaryFile` rows, selects columns, adds metadata, returns a **Pandas DataFrame**.

- `_add_generic_column_names(pdf)`  
  Renames all data columns to `column_0`, `column_1`, ..., keeps `source_file`, `file_modified_ts`.

---

## Example Usage

```python
# Full load, first sheet, columns A-D
load_single_excel(
    file_path="path/to/my_file.xlsx",
    sheet_name=None,
    usecols="A:D",
    target_table="lakehouse_db.my_excel_table",
    mode="full"
)

# Append
load_single_excel(
    file_path="path/to/my_file.xlsx",
    sheet_name="Data",
    usecols="A,B,D",
    target_table="lakehouse_db.my_excel_table",
    mode="append"
)

# Incremental (only reload if file changed)
load_single_excel(
    file_path="path/to/my_file.xlsx",
    sheet_name="Data",
    usecols=["A", "C", "F"],
    target_table="lakehouse_db.my_excel_table",
    mode="incremental"
)
```
