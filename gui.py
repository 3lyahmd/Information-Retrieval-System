
import tkinter as tk
from tkinter import ttk, filedialog, messagebox, scrolledtext
import csv
import os
import sys
import subprocess
from pathlib import Path
import threading

from logic.functions import get_paths
from logic.query_processing import QueryProcessor

# ==========================================
# 1. PROJECT PATHS
# ==========================================

base_dir, dataset_path, output_path = get_paths()

BASE_DIR = Path(base_dir)
OUTPUT_DIR = Path(output_path)
DATASET_DIR = Path(dataset_path)
# ==========================================
# QUERY PROCESSING ENGINE
# ==========================================

query_processor = None
query_loading = False
query_error = None


def prepare_dataset_and_cache():
    """Choose dataset, then run main.py with live output in Terminal."""

    picker = tk.Tk()
    picker.withdraw()
    picker.attributes("-topmost", True)

    selected_dataset = filedialog.askdirectory(
        title="Select Dataset Folder (Cancel = use default dataset)",
        initialdir=str(DATASET_DIR)
    )

    picker.destroy()

    # Cancel = Default Dataset
    if not selected_dataset:
        selected_dataset = str(DATASET_DIR)

    selected_dataset = os.path.abspath(selected_dataset)

    # Validate dataset folder
    if not os.path.isdir(selected_dataset):
        error_root = tk.Tk()
        error_root.withdraw()
        messagebox.showerror(
            "Dataset Error",
            f"Dataset folder does not exist:\n{selected_dataset}"
        )
        error_root.destroy()
        raise SystemExit(1)

    text_files = [
        name for name in os.listdir(selected_dataset)
        if name.lower().endswith(".txt")
        and os.path.isfile(os.path.join(selected_dataset, name))
    ]

    if not text_files:
        error_root = tk.Tk()
        error_root.withdraw()
        messagebox.showerror(
            "Dataset Error",
            "The selected folder does not contain any .txt documents."
        )
        error_root.destroy()
        raise SystemExit(1)

    # Check main.py
    main_file = BASE_DIR / "main.py"

    if not main_file.is_file():
        error_root = tk.Tk()
        error_root.withdraw()
        messagebox.showerror(
            "Startup Error",
            f"main.py was not found:\n{main_file}"
        )
        error_root.destroy()
        raise SystemExit(1)

    print("\n" + "=" * 60)
    print("GUI DATASET STARTUP")
    print("=" * 60)
    print(f"Selected Dataset: {selected_dataset}")
    print("Starting main.py...\n")

    try:
        # stdout and stderr are inherited from the Terminal.
        # -u makes Python output appear immediately.
        process = subprocess.Popen(
            [sys.executable, "-u", str(main_file)],
            cwd=str(BASE_DIR),
            stdin=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace"
        )

        # Send selected dataset to main.py's input prompt.
        process.communicate(input=selected_dataset + "\n")

        return_code = process.returncode

        if return_code != 0:
            error_root = tk.Tk()
            error_root.withdraw()
            messagebox.showerror(
                "Project Startup Failed",
                f"main.py exited with error code: {return_code}\n"
                "Check the Terminal for the full error."
            )
            error_root.destroy()
            raise SystemExit(return_code)

        print("\n" + "=" * 60)
        print("PROJECT PIPELINE FINISHED SUCCESSFULLY")
        print("=" * 60 + "\n")

    except OSError as error:
        error_root = tk.Tk()
        error_root.withdraw()
        messagebox.showerror("Startup Error", str(error))
        error_root.destroy()
        raise SystemExit(1)

    return Path(selected_dataset)



# Run the main pipeline before loading the GUI.
# If the cache is valid, main.py loads saved CSVs and skips Spark.
DATASET_DIR = prepare_dataset_and_cache()


# ==========================================
# 2. COLORS
# ==========================================

# Dark navy + cyan theme inspired by the reference dashboard
SIDEBAR_COLOR = "#0B1428"
BG_COLOR = "#0A1020"
TEXT_COLOR = "#EAF2FF"
ACCENT_COLOR = "#00E5F0"
WHITE = "#14213A"          # Reused as the main panel/card color
MUTED_COLOR = "#91A4C5"
BORDER_COLOR = "#263653"
HOVER_COLOR = "#1B3152"


# ==========================================
# 3. MAIN WINDOW
# ==========================================

root = tk.Tk()

root.title("Information Retrieval System")
root.geometry("1400x850")
root.minsize(1100, 700)
root.configure(bg=BG_COLOR)


# ==========================================
# 4. STYLE
# ==========================================

style = ttk.Style()

style.theme_use("clam")

style.configure(
    "Treeview",
    background=WHITE,
    foreground=TEXT_COLOR,
    rowheight=34,
    fieldbackground=WHITE,
    bordercolor=BORDER_COLOR,
    lightcolor=BORDER_COLOR,
    darkcolor=BORDER_COLOR,
    font=("Arial", 10)
)

style.configure(
    "Treeview.Heading",
    background="#1B2B49",
    foreground=ACCENT_COLOR,
    font=("Arial", 10, "bold"),
    padding=10,
    relief="flat"
)

style.map(
    "Treeview",
    background=[("selected", "#155E75")],
    foreground=[("selected", "#FFFFFF")]
)

style.configure(
    "TEntry",
    fieldbackground="#0E1A30",
    foreground=TEXT_COLOR,
    insertcolor=ACCENT_COLOR,
    bordercolor=BORDER_COLOR,
    lightcolor=BORDER_COLOR,
    darkcolor=BORDER_COLOR,
    padding=8
)

style.configure(
    "TScrollbar",
    background="#1B2B49",
    troughcolor=BG_COLOR,
    bordercolor=BG_COLOR,
    arrowcolor=ACCENT_COLOR
)


# ==========================================
# 5. SIDEBAR
# ==========================================

sidebar = tk.Frame(
    root,
    bg=SIDEBAR_COLOR,
    width=235
)

sidebar.pack(side="left", fill="y")
sidebar.pack_propagate(False)


logo = tk.Label(
    sidebar,
    text="IR SYSTEM",
    font=("Arial", 21, "bold"),
    bg=SIDEBAR_COLOR,
    fg=WHITE
)

logo.pack(pady=(30, 5))


subtitle = tk.Label(
    sidebar,
    text="INFORMATION RETRIEVAL",
    font=("Arial", 8, "bold"),
    bg=SIDEBAR_COLOR,
    fg=MUTED_COLOR
)

subtitle.pack(pady=(0, 25))


# ==========================================
# 6. MAIN AREA
# ==========================================

main_area = tk.Frame(
    root,
    bg=BG_COLOR
)

main_area.pack(
    side="right",
    fill="both",
    expand=True
)


# ==========================================
# 7. HEADER
# ==========================================

header = tk.Frame(
    main_area,
    bg=WHITE,
    height=80
)

header.pack(fill="x")
header.pack_propagate(False)


header_title = tk.Label(
    header,
    text="Dashboard",
    font=("Arial", 21, "bold"),
    bg=WHITE,
    fg=TEXT_COLOR
)

header_title.pack(side="left", padx=30, pady=20)


# ==========================================
# 8. CONTENT AREA
# ==========================================

content = tk.Frame(
    main_area,
    bg=BG_COLOR
)

content.pack(
    fill="both",
    expand=True,
    padx=25,
    pady=25
)


# ==========================================
# 9. CLEAR PAGE
# ==========================================

def clear_page():

    for widget in content.winfo_children():
        widget.destroy()


# ==========================================
# 10. PAGE TITLE
# ==========================================

def create_page_title(title, description):

    tk.Label(
        content,
        text=title,
        font=("Arial", 21, "bold"),
        bg=BG_COLOR,
        fg=TEXT_COLOR
    ).pack(anchor="w", pady=(5, 8))

    tk.Label(
        content,
        text=description,
        font=("Arial", 11),
        bg=BG_COLOR,
        fg=MUTED_COLOR
    ).pack(anchor="w", pady=(0, 20))


# ==========================================
# 11. READ CSV FILE
# ==========================================

def read_csv_file(filename):

    file_path = OUTPUT_DIR / filename

    if not file_path.exists():
        return None, None

    try:

        with open(
            file_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            headers = next(reader, [])
            rows = list(reader)

        return headers, rows

    except Exception as error:

        print("CSV Error:", error)

        return None, None


# ==========================================
# 12. DISPLAY TABLE
# ==========================================

def display_table(parent, headers, rows):

    # Table Container

    table_container = tk.Frame(
        parent,
        bg=WHITE
    )

    table_container.pack(
        fill="both",
        expand=True
    )

    # Search Bar

    search_frame = tk.Frame(
        table_container,
        bg=WHITE
    )

    search_frame.pack(
        fill="x",
        padx=15,
        pady=15
    )

    search_entry = ttk.Entry(
        search_frame,
        font=("Arial", 11)
    )

    search_entry.pack(
        side="left",
        fill="x",
        expand=True,
        padx=(0, 10),
        ipady=5
    )

    search_entry.insert(0, "Search in table...")

    # Records Label

    records_label = tk.Label(
        search_frame,
        text=f"Total Records: {len(rows)}",
        font=("Arial", 10, "bold"),
        bg=WHITE,
        fg=MUTED_COLOR
    )

    records_label.pack(side="right", padx=10)

    # Treeview Frame

    tree_frame = tk.Frame(
        table_container,
        bg=WHITE
    )

    tree_frame.pack(
        fill="both",
        expand=True,
        padx=15,
        pady=(0, 15)
    )

    tree = ttk.Treeview(
        tree_frame,
        columns=headers,
        show="headings"
    )

    # Configure Columns

    for column in headers:

        tree.heading(
            column,
            text=column
        )

        column_width = 650 if column == "Exact document text" else 150
        column_anchor = "w" if column == "Exact document text" else "center"

        tree.column(
            column,
            width=column_width,
            minwidth=100,
            anchor=column_anchor
        )

    # Scrollbars

    vertical_scroll = ttk.Scrollbar(
        tree_frame,
        orient="vertical",
        command=tree.yview
    )

    horizontal_scroll = ttk.Scrollbar(
        tree_frame,
        orient="horizontal",
        command=tree.xview
    )

    tree.configure(
        yscrollcommand=vertical_scroll.set,
        xscrollcommand=horizontal_scroll.set
    )

    tree.grid(
        row=0,
        column=0,
        sticky="nsew"
    )

    vertical_scroll.grid(
        row=0,
        column=1,
        sticky="ns"
    )

    horizontal_scroll.grid(
        row=1,
        column=0,
        sticky="ew"
    )

    tree_frame.rowconfigure(0, weight=1)
    tree_frame.columnconfigure(0, weight=1)

    # Insert Data

    def populate_table(data):

        tree.delete(*tree.get_children())

        for row in data:

            tree.insert(
                "",
                "end",
                values=row
            )

        records_label.config(
            text=f"Showing {len(data)} Records"
        )

    populate_table(rows)

    # Search Function

    def search_table():

        keyword = search_entry.get().strip().lower()

        if keyword == "search in table...":
            keyword = ""

        filtered_rows = [
            row for row in rows
            if any(
                keyword in str(value).lower()
                for value in row
            )
        ]

        populate_table(filtered_rows)

    def reset_search():

        search_entry.delete(0, tk.END)

        populate_table(rows)

    search_button = tk.Button(
        search_frame,
        text="Search",
        command=search_table,
        bg=ACCENT_COLOR,
        fg="#061321",
        activebackground="#00B7C2",
        activeforeground="#061321",
        relief="flat",
        padx=15,
        pady=6,
        cursor="hand2"
    )

    search_button.pack(side="left", padx=5)

    reset_button = tk.Button(
        search_frame,
        text="Reset",
        command=reset_search,
        bg="#1B2B49",
        fg=TEXT_COLOR,
        relief="flat",
        padx=15,
        pady=6,
        cursor="hand2"
    )

    reset_button.pack(side="left", padx=5)

    search_entry.bind(
        "<Return>",
        lambda event: search_table()
    )


# ==========================================
# 13. GENERAL CSV PAGE
# ==========================================

def show_csv_page(title, description, filename):

    clear_page()

    header_title.config(text=title)

    create_page_title(
        title,
        description
    )

    headers, rows = read_csv_file(filename)

    if headers is None:

        tk.Label(
            content,
            text=f"File not found or could not be read:\n{filename}",
            font=("Arial", 13),
            bg=BG_COLOR,
            fg="#FF7B8B"
        ).pack(pady=30)

        return

    if not rows:

        tk.Label(
            content,
            text="No data available in this file.",
            font=("Arial", 13),
            bg=BG_COLOR,
            fg=MUTED_COLOR
        ).pack(pady=30)

        return

    display_table(
        content,
        headers,
        rows
    )


# ==========================================
# 14. DASHBOARD PAGE
# ==========================================

def show_dashboard():

    clear_page()

    header_title.config(text="Dashboard")

    create_page_title(
        "Welcome to Information Retrieval System",
        "Search, retrieve and analyze your documents easily."
    )

    # Count Documents

    if DATASET_DIR.exists():

        document_count = len([
            file for file in DATASET_DIR.iterdir()
            if file.is_file() and file.suffix.lower() == ".txt"
        ])

    else:

        document_count = 0

    # Count Output Files

    output_count = 0

    if OUTPUT_DIR.exists():

        output_count = len([
            file for file in OUTPUT_DIR.iterdir()
            if file.is_file() and file.suffix.lower() == ".csv"
        ])

    # Dashboard Cards

    cards_frame = tk.Frame(
        content,
        bg=BG_COLOR
    )

    cards_frame.pack(
        fill="x",
        pady=20
    )

    def create_card(title, value):

        card = tk.Frame(
            cards_frame,
            bg=WHITE,
            height=130,
            highlightbackground=BORDER_COLOR,
            highlightthickness=1
        )

        card.pack(
            side="left",
            padx=8,
            expand=True,
            fill="x"
        )

        card.pack_propagate(False)

        tk.Label(
            card,
            text=title,
            font=("Arial", 12),
            bg=WHITE,
            fg=MUTED_COLOR
        ).pack(pady=(25, 5))

        tk.Label(
            card,
            text=str(value),
            font=("Arial", 25, "bold"),
            bg=WHITE,
            fg=ACCENT_COLOR
        ).pack()

    create_card(
        "Documents",
        document_count
    )

    create_card(
        "Search Methods",
        3
    )

    create_card(
        "CSV Output Files",
        output_count
    )

    # Project Information

    info_frame = tk.Frame(
        content,
        bg=WHITE,
        padx=20,
        pady=20
    )

    info_frame.pack(
        fill="x",
        pady=25
    )

    tk.Label(
        info_frame,
        text="Project Overview",
        font=("Arial", 16, "bold"),
        bg=WHITE,
        fg=TEXT_COLOR
    ).pack(anchor="w", pady=(0, 15))

    overview = [
        "Positional Index",
        "Term Frequency (TF)",
        "Document Frequency (DF)",
        "Inverse Document Frequency (IDF)",
        "TF-IDF",
        "Normalized TF-IDF",
        "Phrase Queries",
        "Cosine Similarity",
        "Boolean Queries"
    ]

    for item in overview:

        tk.Label(
            info_frame,
            text="• " + item,
            font=("Arial", 11),
            bg=WHITE,
            fg=MUTED_COLOR
        ).pack(anchor="w", pady=3)


# ==========================================
# 15. DOCUMENTS PAGE
# ==========================================

def show_documents():

    show_csv_page(
        "Documents",
        "View the original text and word count of every document.",
        "documents.csv"
    )


# ==========================================
# 15. POSITIONAL INDEX PAGE
# ==========================================

def show_positional_index():

    show_csv_page(
        "Positional Index",
        "View terms, documents and their positions.",
        "positional_index.csv"
    )


# ==========================================
# 16. TF MATRIX PAGE
# ==========================================

def show_tf_matrix():

    clear_page()

    header_title.config(text="TF Matrix")

    create_page_title(
        "Term Frequency Matrix",
        "View term frequency for each document."
    )

    headers, rows = read_csv_file(
        "term_statistics.csv"
    )

    if headers is None:

        tk.Label(
            content,
            text="term_statistics.csv not found!",
            bg=BG_COLOR,
            fg="#FF7B8B"
        ).pack(pady=30)

        return

    # Convert Long Format to Matrix

    terms = sorted(set(row[0] for row in rows))

    documents = sorted(set(row[1] for row in rows))

    matrix_headers = ["Term"] + documents

    matrix_rows = []

    for term in terms:

        term_values = [term]

        for document in documents:

            value = "0"

            for row in rows:

                if row[0] == term and row[1] == document:

                    value = row[2]
                    break

            term_values.append(value)

        matrix_rows.append(term_values)

    display_table(
        content,
        matrix_headers,
        matrix_rows
    )


# ==========================================
# 17. DF & IDF PAGE
# ==========================================

def show_df_idf():

    show_csv_page(
        "DF & IDF",
        "View Document Frequency and Inverse Document Frequency.",
        "term_statistics_summary.csv"
    )


# ==========================================
# 18. TF-IDF PAGE
# ==========================================

def show_tfidf():

    show_csv_page(
        "TF-IDF",
        "View TF-IDF values for documents and terms.",
        "tfidf.csv"
    )


# ==========================================
# 19. NORMALIZED TF-IDF PAGE
# ==========================================

def show_normalized_tfidf():

    show_csv_page(
        "Normalized TF-IDF",
        "View normalized TF-IDF values.",
        "normalized_tfidf.csv"
    )


# ==========================================
# 20. PHRASE SEARCH PAGE
# ==========================================

def show_phrase_search():

    clear_page()

    header_title.config(text="Phrase Search")

    create_page_title(
        "Phrase Query Search",
        "Find documents containing an exact phrase."
    )

    headers, rows = read_csv_file(
        "phrase_queries.csv"
    )

    if headers is None:

        tk.Label(
            content,
            text="phrase_queries.csv not found!",
            bg=BG_COLOR,
            fg="#FF7B8B"
        ).pack(pady=30)

        return

    frame = tk.Frame(
        content,
        bg=WHITE,
        padx=20,
        pady=20
    )

    frame.pack(fill="x", pady=(0, 20))

    tk.Label(
        frame,
        text="Enter Phrase:",
        font=("Arial", 12, "bold"),
        bg=WHITE
    ).pack(anchor="w", pady=5)

    phrase_entry = ttk.Entry(
        frame,
        font=("Arial", 12)
    )

    phrase_entry.pack(
        fill="x",
        pady=10,
        ipady=5
    )

    tk.Label(
        frame,
        text='Example: machine learning',
        font=("Arial", 10),
        bg=WHITE,
        fg=MUTED_COLOR
    ).pack(anchor="w")

    result_frame = tk.Frame(
        content,
        bg=BG_COLOR
    )

    result_frame.pack(
        fill="both",
        expand=True
    )

    def search_phrase():

        phrase = phrase_entry.get().strip().lower()

        if not phrase:

            return

        filtered = [
            row for row in rows
            if phrase in row[0].lower()
        ]

        for widget in result_frame.winfo_children():
            widget.destroy()

        if not filtered:

            tk.Label(
                result_frame,
                text="No matching phrase found in saved results.",
                font=("Arial", 12),
                bg=BG_COLOR,
                fg="#FF7B8B"
            ).pack(pady=20)

            return

        display_table(
            result_frame,
            headers,
            filtered
        )

    tk.Button(
        frame,
        text="Search Phrase",
        command=search_phrase,
        bg=ACCENT_COLOR,
        fg="#061321",
        activebackground="#00B7C2",
        activeforeground="#061321",
        relief="flat",
        font=("Arial", 10, "bold"),
        padx=20,
        pady=8,
        cursor="hand2"
    ).pack(anchor="w", pady=10)

    phrase_entry.bind(
        "<Return>",
        lambda event: search_phrase()
    )

    display_table(
        result_frame,
        headers,
        rows
    )


# ==========================================
# 21. SIMILARITY PAGE
# ==========================================

def show_similarity():

    show_csv_page(
        "Cosine Similarity",
        "View similarity scores between queries and documents.",
        "similarity.csv"
    )


# ==========================================
# 22. BOOLEAN SEARCH PAGE
# ==========================================

def show_boolean_search():

    clear_page()

    header_title.config(text="Boolean Search")

    create_page_title(
        "Boolean Query Search",
        "View saved results for Boolean queries."
    )

    headers, rows = read_csv_file(
        "boolean_queries.csv"
    )

    if headers is None:

        tk.Label(
            content,
            text="boolean_queries.csv not found!",
            bg=BG_COLOR,
            fg="#FF7B8B"
        ).pack(pady=30)

        return

    frame = tk.Frame(
        content,
        bg=WHITE,
        padx=20,
        pady=20
    )

    frame.pack(fill="x", pady=(0, 20))

    tk.Label(
        frame,
        text="Enter Boolean Query:",
        font=("Arial", 12, "bold"),
        bg=WHITE
    ).pack(anchor="w", pady=5)

    query_entry = ttk.Entry(
        frame,
        font=("Arial", 12)
    )

    query_entry.pack(
        fill="x",
        pady=10,
        ipady=5
    )

    tk.Label(
        frame,
        text="Example: machine learning AND data science",
        font=("Arial", 10),
        bg=WHITE,
        fg=MUTED_COLOR
    ).pack(anchor="w")

    result_frame = tk.Frame(
        content,
        bg=BG_COLOR
    )

    result_frame.pack(
        fill="both",
        expand=True
    )

    def search_boolean():

        query = query_entry.get().strip().lower()

        if not query:
            return

        filtered = [
            row for row in rows
            if query in row[0].lower()
        ]

        for widget in result_frame.winfo_children():
            widget.destroy()

        if not filtered:

            tk.Label(
                result_frame,
                text="No matching Boolean query found in saved results.",
                font=("Arial", 12),
                bg=BG_COLOR,
                fg="#FF7B8B"
            ).pack(pady=20)

            return

        display_table(
            result_frame,
            headers,
            filtered
        )

    tk.Button(
        frame,
        text="Run Boolean Search",
        command=search_boolean,
        bg=ACCENT_COLOR,
        fg="#061321",
        activebackground="#00B7C2",
        activeforeground="#061321",
        relief="flat",
        font=("Arial", 10, "bold"),
        padx=20,
        pady=8,
        cursor="hand2"
    ).pack(anchor="w", pady=10)

    query_entry.bind(
        "<Return>",
        lambda event: search_boolean()
    )

    display_table(
        result_frame,
        headers,
        rows
    )



# ==========================================
# LIVE SEARCH RESULTS PAGE
# ==========================================

def show_live_results_page(headers, rows, query_text):

    clear_page()

    header_title.config(text="Search Results")

    create_page_title(
        "Search Results",
        f"Results for: {query_text}"
    )

    # Back Button
    tk.Button(
        content,
        text="← Back to Search",
        command=show_live_query_search,
        bg="#1B2B49",
        fg=TEXT_COLOR,
        activebackground="#263F65",
        relief="flat",
        font=("Arial", 11, "bold"),
        padx=20,
        pady=10,
        cursor="hand2"
    ).pack(anchor="w", pady=(0, 15))

    # Results Container
    result_frame = tk.Frame(
        content,
        bg=WHITE
    )
    result_frame.pack(
        fill="both",
        expand=True
    )

    if not rows:

        tk.Label(
            result_frame,
            text="No matching documents found.",
            font=("Arial", 16, "bold"),
            bg=WHITE,
            fg="#FF7B8B"
        ).pack(expand=True)

        return

    # Table Style
    style.configure(
        "Results.Treeview",
        background=WHITE,
        foreground=TEXT_COLOR,
        fieldbackground=WHITE,
        rowheight=45,
        font=("Arial", 13)
    )

    style.configure(
        "Results.Treeview.Heading",
        background="#1B2B49",
        foreground=ACCENT_COLOR,
        font=("Arial", 13, "bold"),
        padding=15
    )

    tree_frame = tk.Frame(
        result_frame,
        bg=WHITE
    )
    tree_frame.pack(
        fill="both",
        expand=True,
        padx=15,
        pady=15
    )

    tree = ttk.Treeview(
        tree_frame,
        columns=headers,
        show="headings",
        style="Results.Treeview"
    )

    for column in headers:

        tree.heading(
            column,
            text=column
        )

        tree.column(
            column,
            width=300,
            minwidth=150,
            anchor="center",
            stretch=True
        )

    vertical_scroll = ttk.Scrollbar(
        tree_frame,
        orient="vertical",
        command=tree.yview
    )

    horizontal_scroll = ttk.Scrollbar(
        tree_frame,
        orient="horizontal",
        command=tree.xview
    )

    tree.configure(
        yscrollcommand=vertical_scroll.set,
        xscrollcommand=horizontal_scroll.set
    )

    tree.grid(row=0, column=0, sticky="nsew")
    vertical_scroll.grid(row=0, column=1, sticky="ns")
    horizontal_scroll.grid(row=1, column=0, sticky="ew")

    tree_frame.rowconfigure(0, weight=1)
    tree_frame.columnconfigure(0, weight=1)

    for row in rows:

        tree.insert(
            "",
            "end",
            values=row
        )

# ==========================================
# LIVE QUERY SEARCH PAGE
# ==========================================


# ==========================================
# LIVE QUERY SEARCH PAGE
# ==========================================

def show_live_query_search():

    global query_processor, query_loading, query_error

    clear_page()
    page_id = content

    header_title.config(text="Live Query Search")

    create_page_title(
        "Live Query Processing",
        "Search your dataset using Term, Phrase and Boolean queries."
    )

    # SEARCH PANEL
    search_frame = tk.Frame(
        content,
        bg=WHITE,
        padx=20,
        pady=20
    )
    search_frame.pack(fill="x", pady=(0, 20))

    tk.Label(
        search_frame,
        text="Search Type:",
        font=("Arial", 11, "bold"),
        bg=WHITE,
        fg=TEXT_COLOR
    ).pack(anchor="w", pady=(0, 8))

    search_type = ttk.Combobox(
        search_frame,
        values=["Term Search", "Phrase Search", "Boolean Search"],
        state="readonly",
        font=("Arial", 11)
    )
    search_type.current(0)
    search_type.pack(fill="x", pady=(0, 15), ipady=5)

    tk.Label(
        search_frame,
        text="Enter Your Query:",
        font=("Arial", 11, "bold"),
        bg=WHITE,
        fg=TEXT_COLOR
    ).pack(anchor="w", pady=(0, 8))

    query_entry = ttk.Entry(
        search_frame,
        font=("Arial", 12)
    )
    query_entry.pack(fill="x", pady=(0, 10), ipady=7)

    example_label = tk.Label(
        search_frame,
        text="Example: machine",
        font=("Arial", 10),
        bg=WHITE,
        fg=MUTED_COLOR
    )
    example_label.pack(anchor="w")

    def update_example(event=None):

        examples = {
            "Term Search": "Example: machine",
            "Phrase Search": "Example: machine learning",
            "Boolean Search": "Example: machine learning AND data science"
        }

        example_label.config(
            text=examples.get(search_type.get(), "")
        )

    search_type.bind(
        "<<ComboboxSelected>>",
        update_example
    )

    # STATUS
    status_label = tk.Label(
        content,
        text="",
        font=("Arial", 10, "bold"),
        bg=BG_COLOR,
        fg=MUTED_COLOR
    )
    status_label.pack(anchor="w", pady=(0, 10))

    # RESULTS FRAME
    result_frame = tk.Frame(
        content,
        bg=WHITE
    )
    result_frame.pack(
        fill="both",
        expand=True
    )

    # SEARCH BUTTON
    search_button = tk.Button(
        search_frame,
        text="Run Search",
        bg=ACCENT_COLOR,
        fg="#061321",
        activebackground="#00B7C2",
        relief="flat",
        font=("Arial", 10, "bold"),
        padx=25,
        pady=9,
        cursor="hand2"
    )
    search_button.pack(
        anchor="w",
        pady=(15, 0)
    )

    # ======================================
    # DISPLAY RESULTS - WITHOUT TABLE SEARCH
    # ======================================


    # ======================================
    # DISPLAY RESULTS - LARGE TABLE
    # ======================================

    def display_results(headers, rows):

        for widget in result_frame.winfo_children():
            widget.destroy()

        if not rows:

            tk.Label(
                result_frame,
                text="No matching documents found.",
                font=("Arial", 16, "bold"),
                bg=WHITE,
                fg="#FF7B8B"
            ).pack(expand=True)

            return

        result_frame.pack_propagate(False)

        tree_frame = tk.Frame(
            result_frame,
            bg=WHITE
        )
        tree_frame.pack(
            fill="both",
            expand=True,
            padx=15,
            pady=15
        )

        tree = ttk.Treeview(
            tree_frame,
            columns=headers,
            show="headings"
        )

        # Larger font and row height
        style.configure(
            "Live.Treeview",
            background=WHITE,
            foreground=TEXT_COLOR,
            rowheight=48,
            fieldbackground=WHITE,
            font=("Arial", 13)
        )

        style.configure(
            "Live.Treeview.Heading",
            background="#1B2B49",
            foreground=ACCENT_COLOR,
            font=("Arial", 13, "bold"),
            padding=15
        )

        tree.configure(style="Live.Treeview")

        # Column widths
        for column in headers:

            tree.heading(
                column,
                text=column
            )

            if column == "Document":
                width = 250
            elif column == "Cosine Similarity":
                width = 350
            else:
                width = 450

            tree.column(
                column,
                width=width,
                minwidth=150,
                anchor="center",
                stretch=True
            )

        vertical_scroll = ttk.Scrollbar(
            tree_frame,
            orient="vertical",
            command=tree.yview
        )

        horizontal_scroll = ttk.Scrollbar(
            tree_frame,
            orient="horizontal",
            command=tree.xview
        )

        tree.configure(
            yscrollcommand=vertical_scroll.set,
            xscrollcommand=horizontal_scroll.set
        )

        tree.grid(
            row=0,
            column=0,
            sticky="nsew"
        )

        vertical_scroll.grid(
            row=0,
            column=1,
            sticky="ns"
        )

        horizontal_scroll.grid(
            row=1,
            column=0,
            sticky="ew"
        )

        tree_frame.rowconfigure(0, weight=1)
        tree_frame.columnconfigure(0, weight=1)

        for row in rows:

            tree.insert(
                "",
                "end",
                values=row
            )
        

    # ======================================
    # SAVE RESULTS
    # ======================================

    def save_query_results(query_type, query, rows):

        csv_file = OUTPUT_DIR / "query_processing.csv"

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        file_exists = (
            csv_file.exists()
            and csv_file.stat().st_size > 0
        )

        with open(
            csv_file,
            "a",
            newline="",
            encoding="utf-8-sig"
        ) as file:

            writer = csv.writer(file)

            if not file_exists:

                writer.writerow([
                    "Query Type",
                    "Query",
                    "Document",
                    "Cosine Similarity",
                    "Positions"
                ])

            for row in rows:

                writer.writerow([
                    query_type,
                    query,
                    row[0],
                    row[1],
                    row[2]
                ])

    # ======================================
    # FINISH SEARCH
    # ======================================

    def finish_search(method, query_text, rows):

        search_button.config(
            state="normal"
        )

        if rows is None:

            status_label.config(
                text="Invalid Boolean Query.",
                fg="#FF7B8B"
            )

            messagebox.showwarning(
                "Invalid Boolean Query",
                "Use AND or AND NOT between the query groups."
            )

            return

        headers = [
            "Document",
            "Cosine Similarity",
            "Positions"
        ]

        show_live_results_page(
                headers,
                rows,
                query_text
)

        if rows:

            save_query_results(
                method,
                query_text,
                rows
            )

            status_label.config(
                text=f"Found {len(rows)} matching documents.",
                fg=ACCENT_COLOR
            )

        else:

            status_label.config(
                text="No matching documents found.",
                fg="#FF7B8B"
            )

    # ======================================
    # SEARCH ERROR
    # ======================================

    def finish_error(error_message):

        search_button.config(
            state="normal"
        )

        status_label.config(
            text="An error occurred during search.",
            fg="#FF7B8B"
        )

        messagebox.showerror(
            "Search Error",
            error_message
        )

    # ======================================
    # SEARCH EXECUTION
    # ======================================

    def run_search():

        if query_processor is None:

            messagebox.showwarning(
                "Please Wait",
                "The search engine is still loading."
            )

            return

        query = query_entry.get().strip().lower()

        if not query:

            messagebox.showwarning(
                "Empty Query",
                "Enter a search query."
            )

            return

        selected = search_type.get()

        if selected == "Term Search" and len(query.split()) != 1:

            messagebox.showwarning(
                "Invalid Term",
                "Term Search accepts only one word."
            )

            return

        if selected == "Phrase Search" and len(query.split()) < 2:

            messagebox.showwarning(
                "Invalid Phrase",
                "Enter at least two words."
            )

            return

        status_label.config(
            text="Searching...",
            fg=MUTED_COLOR
        )

        search_button.config(
            state="disabled"
        )

        def search_worker():

            try:

                if selected == "Term Search":

                    matches = query_processor.term_search(query)

                    ranked = query_processor.rank_results(
                        matches,
                        query
                    )

                    rows = [
                        [doc, f"{score:.6f}", ""]
                        for doc, score in ranked
                    ]

                elif selected == "Phrase Search":

                    matches = query_processor.phrase_search(query)

                    ranked = query_processor.rank_results(
                        list(matches.keys()),
                        query
                    )

                    rows = [
                        [
                            doc,
                            f"{score:.6f}",
                            " ".join(map(str, matches[doc]))
                        ]
                        for doc, score in ranked
                    ]

                else:

                    matches, ranking_query = (
                        query_processor.boolean_search(query)
                    )

                    if not ranking_query:

                        rows = None

                    else:

                        ranked = query_processor.rank_results(
                            matches,
                            ranking_query
                        )

                        rows = [
                            [doc, f"{score:.6f}", ""]
                            for doc, score in ranked
                        ]

                root.after(
                    0,
                    lambda result=rows: finish_search(
                        selected,
                        query,
                        result
                    )
                )

            except Exception as error:

                error_text = str(error)

                root.after(
                    0,
                    lambda message=error_text: finish_error(message)
                )

        threading.Thread(
            target=search_worker,
            daemon=True
        ).start()

    search_button.config(
        command=run_search
    )

    query_entry.bind(
        "<Return>",
        lambda event: run_search()
    )

    # ======================================
    # LOAD QUERY PROCESSOR
    # ======================================

    def load_processor():

        global query_processor, query_loading, query_error

        if query_processor is not None:

            status_label.config(
                text="Search engine ready!",
                fg=ACCENT_COLOR
            )

            return

        if query_loading:
            return

        query_loading = True
        query_error = None

        search_button.config(
            state="disabled"
        )

        status_label.config(
            text="Loading PySpark search engine...",
            fg=MUTED_COLOR
        )

        def loading_worker():

            global query_processor, query_loading, query_error

            print("DEBUG: Worker started", flush=True)

            try:

                print(
                    "DEBUG: Creating QueryProcessor...",
                    flush=True
                )

                processor = QueryProcessor(
                    selected_dataset=str(DATASET_DIR)
                )

                query_processor = processor
                query_error = None

                print(
                    "DEBUG: QueryProcessor created successfully",
                    flush=True
                )

            except Exception as error:

                query_error = str(error)

                print(
                    f"DEBUG ERROR: {error}",
                    flush=True
                )

            finally:

                query_loading = False

                print(
                    "DEBUG: Worker finished",
                    flush=True
                )

        threading.Thread(
            target=loading_worker,
            daemon=True
        ).start()


        def check_loading():

            # Stop if the Live Query Search page was closed
            if not content.winfo_exists():
                return

            # Stop if this page's status label was destroyed
            if not status_label.winfo_exists():
                return

            if query_loading:

                root.after(300, check_loading)
                return

            if query_error:

                status_label.config(
                    text="Could not load search engine.",
                    fg="#FF7B8B"
                )

                search_button.config(
                    state="disabled"
                )

                messagebox.showerror(
                    "Query Processing Error",
                    query_error
                )

                return

            if query_processor is not None:

                status_label.config(
                    text=(
                        f"Search engine ready! "
                        f"{len(query_processor.documents)} documents loaded."
                    ),
                    fg=ACCENT_COLOR
                )

                search_button.config(
                    state="normal"
                )

        root.after(
            300,
            check_loading
        )

    load_processor()

# ==========================================
# 23. SIDEBAR BUTTONS
# ==========================================

def create_sidebar_button(text, command):

    button = tk.Button(
        sidebar,
        text=text,
        font=("Arial", 10, "bold"),
        bg=SIDEBAR_COLOR,
        fg=TEXT_COLOR,
        activebackground="#123A50",
        activeforeground=ACCENT_COLOR,
        relief="flat",
        anchor="w",
        padx=20,
        pady=13,
        bd=0,
        highlightthickness=0,
        cursor="hand2",
        command=command
    )

    button.pack(
        fill="x",
        padx=10,
        pady=2
    )

    return button


# ==========================================
# 24. NAVIGATION
# ==========================================

create_sidebar_button(
    "Dashboard",
    show_dashboard
)

create_sidebar_button(
    "Documents",
    show_documents
)

create_sidebar_button(
    "Positional Index",
    show_positional_index
)

create_sidebar_button(
    "TF Matrix",
    show_tf_matrix
)

create_sidebar_button(
    "DF & IDF",
    show_df_idf
)

create_sidebar_button(
    "TF-IDF",
    show_tfidf
)

create_sidebar_button(
    "Normalized TF-IDF",
    show_normalized_tfidf
)

create_sidebar_button(
    "Phrase Search",
    show_phrase_search
)

create_sidebar_button(
    "Similarity",
    show_similarity
)

create_sidebar_button(
    "Boolean Search",
    show_boolean_search
)
create_sidebar_button(
    "Live Query Search",
    show_live_query_search
)

# ==========================================
# 25. START APPLICATION
# ==========================================

show_dashboard()

root.mainloop()