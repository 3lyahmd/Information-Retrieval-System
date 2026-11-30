
import os
import sys
import csv
import hashlib
import subprocess

from logic.functions import get_paths


# ==================================================
# 1. PROJECT PATHS
# ==================================================

project_path, dataset_path, output_path = get_paths()

os.makedirs(output_path, exist_ok=True)

default_dataset_path = os.path.join(project_path, "data set")


# ==================================================
# 2. DATASET PATH INPUT
# ==================================================

print("\n========== DATASET LOCATION ==========")
print("Default Path:", default_dataset_path)

dataset_input = input(
    "\nEnter Dataset Path (Press Enter for default): "
).strip().strip('"')

if dataset_input:
    dataset_path = os.path.abspath(dataset_input)
else:
    dataset_path = default_dataset_path

if not os.path.isdir(dataset_path):
    print("\nERROR: Dataset folder does not exist!")
    sys.exit(1)

os.environ["IR_DATASET_PATH"] = dataset_path

print("\nSelected Dataset:", dataset_path)


# ==================================================
# 3. PROJECT SCRIPTS
# ==================================================

scripts = [
    "logic/documents.py",
    "logic/positional_index.py",
    "logic/term_statistics.py",
    "logic/tfidf.py",
    "logic/phrase_queries.py",
    "logic/similarity.py",
    "logic/boolean_queries.py"
]


# ==================================================
# 4. REQUIRED CSV OUTPUTS
# ==================================================

required_outputs = [
    "documents.csv",
    "positional_index.csv",
    "term_statistics.csv",
    "term_statistics_summary.csv",
    "tfidf.csv",
    "normalized_tfidf.csv",
    "phrase_queries.csv",
    "similarity.csv",
    "boolean_queries.csv"
]


# ==================================================
# 5. CALCULATE CACHE SIGNATURE
# ==================================================

def calculate_signature():

    signature = hashlib.sha256()

    files_to_check = []

    # Dataset files
    for filename in os.listdir(dataset_path):

        if filename.lower().endswith(".txt"):

            files_to_check.append(
                os.path.join(dataset_path, filename)
            )

    # Logic files
    for script in scripts:

        files_to_check.append(
            os.path.join(project_path, script)
        )

    files_to_check.sort()

    for file_path in files_to_check:

        absolute_path = os.path.abspath(file_path)

        signature.update(
            absolute_path.encode("utf-8")
        )

        with open(file_path, "rb") as file:
            signature.update(file.read())

    return signature.hexdigest()


# ==================================================
# 6. CACHE FILE
# ==================================================

cache_file = os.path.join(
    output_path,
    "cache_signature.txt"
)

terminal_log_file = os.path.join(
    output_path,
    "terminal_results.txt"
)

# ==================================================
# 7. CHECK CACHE
# ==================================================

def cache_is_valid():

    if not os.path.exists(cache_file):
        return False
    
    if not os.path.exists(terminal_log_file):
        return False

    for filename in required_outputs:

        file_path = os.path.join(output_path, filename)

        if not os.path.exists(file_path):
            return False

        if os.path.getsize(file_path) == 0:
            return False

    with open(
        cache_file,
        "r",
        encoding="utf-8"
    ) as file:

        saved_signature = file.read().strip()

    current_signature = calculate_signature()

    return saved_signature == current_signature
# ==================================================
# 8. DISPLAY SAVED TERMINAL RESULTS
# ==================================================

def display_saved_results():

    with open(
        terminal_log_file,
        "r",
        encoding="utf-8"
    ) as file:

        print(file.read(), end="")


# ==================================================
# 9. CREATE EXCEL WORKBOOK
# ==================================================

def combine_all_results():

    from openpyxl import Workbook

    from openpyxl.styles import (
        Font,
        PatternFill,
        Alignment,
        Border,
        Side
    )

    from openpyxl.utils import get_column_letter

    combined_file = os.path.join(
        output_path,
        "all_results.xlsx"
    )

    workbook = Workbook()

    # Remove default sheet
    default_sheet = workbook.active
    workbook.remove(default_sheet)

    # Excel formatting
    header_fill = PatternFill(
        fill_type="solid",
        fgColor="1F4E78"
    )

    header_font = Font(
        bold=True,
        color="FFFFFF"
    )

    thin_side = Side(
        style="thin",
        color="D9E1F2"
    )

    thin_border = Border(
        left=thin_side,
        right=thin_side,
        top=thin_side,
        bottom=thin_side
    )

    # CSV to Excel sheet names
    sheet_names = {
        "documents.csv": "Documents",
        "positional_index.csv": "Positional Index",
        "term_statistics.csv": "Term Statistics",
        "term_statistics_summary.csv": "Statistics Summary",
        "tfidf.csv": "TF-IDF",
        "normalized_tfidf.csv": "Normalized TF-IDF",
        "phrase_queries.csv": "Phrase Queries",
        "similarity.csv": "Similarity",
        "boolean_queries.csv": "Boolean Queries"
    }

    # Add interactive query results if available
    query_processing_file = os.path.join(
        output_path,
        "query_processing.csv"
    )

    if (
        os.path.exists(query_processing_file)
        and os.path.getsize(query_processing_file) > 0
    ):

        sheet_names["query_processing.csv"] = "Query Processing"

    # Create Excel sheets
    for filename, sheet_name in sheet_names.items():

        file_path = os.path.join(
            output_path,
            filename
        )

        if not os.path.exists(file_path):
            print(f"\nWARNING: {filename} not found. Skipping.")
            continue

        sheet = workbook.create_sheet(
            title=sheet_name
        )

        with open(
            file_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            for row_index, row in enumerate(reader, start=1):

                for col_index, value in enumerate(row, start=1):

                    cell = sheet.cell(
                        row=row_index,
                        column=col_index,
                        value=value
                    )

                    cell.alignment = Alignment(
                        horizontal="center",
                        vertical="center"
                    )

                    if row_index == 1:

                        cell.fill = header_fill
                        cell.font = header_font

                    else:

                        cell.border = thin_border

        # Freeze header
        sheet.freeze_panes = "A2"

        # Add filters
        sheet.auto_filter.ref = sheet.dimensions

        # Adjust column widths
        for column in sheet.columns:

            max_length = 0

            column_letter = get_column_letter(
                column[0].column
            )

            for cell in column:

                if cell.value is not None:

                    max_length = max(
                        max_length,
                        len(str(cell.value))
                    )

            sheet.column_dimensions[column_letter].width = min(
                max_length + 4,
                40
            )

        sheet.row_dimensions[1].height = 25

    # Save workbook
    workbook.save(combined_file)

    print("\n" + "=" * 60)
    print("EXCEL WORKBOOK CREATED SUCCESSFULLY")
    print("=" * 60)

    print(f"File: {combined_file}")
    print(f"Total Sheets: {len(workbook.sheetnames)}")

    print("\nSheets:")

    for index, name in enumerate(workbook.sheetnames, start=1):
        print(f"{index}. {name}")


# ==================================================
# 10. PROJECT HEADER
# ==================================================

print("\n" + "=" * 60)
print("       INFORMATION RETRIEVAL PROJECT")
print("=" * 60, flush=True)


# ==================================================
# 11. USE CACHE OR RUN SPARK
# ==================================================

if cache_is_valid():

    print("\nCACHE FOUND!")
    print("Dataset and scripts have not changed.")
    print("Loading saved results without running Spark...\n")

    display_saved_results()

else:

    print("\nCACHE NOT FOUND OR PROJECT CHANGED.")
    print("Running all project tasks...\n", flush=True)

    terminal_output = []

    for index, script in enumerate(scripts, start=1):

        script_path = os.path.join(
            project_path,
            script
        )

        step_header = (
            f"\n{'=' * 60}\n"
            f"STEP {index}: Running {script}\n"
            f"{'=' * 60}"
        )

        print(step_header, flush=True)
        terminal_output.append(step_header)

        result = subprocess.run(
            [sys.executable, "-u", script_path],
            cwd=project_path,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace"
        )

        unwanted_messages = [
            "SUCCESS: The process with PID",
            "WARNING: Using incubator modules",
            "WARNING: package sun.security.action",
            "UserWarning: Please install psutil",
            "Using Spark's default log4j profile",
            "Setting default log level to",
            "To adjust logging level use sc.setLogLevel"
        ]

        for line in result.stdout.splitlines():

            if not any(
                message in line
                for message in unwanted_messages
            ):

                print(line)
                terminal_output.append(line)

        if result.returncode != 0:

            print(f"\nERROR: {script} failed!")
            print("Cache signature was not updated.")

            sys.exit(result.returncode)

        finished_message = f"\nFinished: {script}"

        print(finished_message, flush=True)
        terminal_output.append(finished_message)

    # Verify CSV files
    missing_outputs = []

    for filename in required_outputs:

        file_path = os.path.join(
            output_path,
            filename
        )

        if (
            not os.path.exists(file_path)
            or os.path.getsize(file_path) == 0
        ):

            missing_outputs.append(filename)

    if missing_outputs:

        print("\nERROR: Some CSV files are missing or empty:")

        for filename in missing_outputs:
            print(f"- {filename}")

        print("\nCache signature was not saved.")

        sys.exit(1)

    # Save original Terminal formatting
    with open(
        terminal_log_file,
        "w",
        encoding="utf-8"
    ) as file:

        file.write("\n".join(terminal_output))

    # Save cache signature
    current_signature = calculate_signature()

    with open(
        cache_file,
        "w",
        encoding="utf-8"
    ) as file:

        file.write(current_signature)

    print("\nAll CSV files were generated successfully.")
    print("Terminal results saved.")
    print("Cache signature saved.")

# ==================================================
# 12. CREATE EXCEL WORKBOOK
# ==================================================

combine_all_results()


# ==================================================
# 13. PROJECT COMPLETED
# ==================================================

print("\n" + "=" * 60)
print("       PROJECT COMPLETED SUCCESSFULLY")
print("=" * 60)
