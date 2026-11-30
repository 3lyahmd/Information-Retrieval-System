import os
import sys
import csv
import math
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from logic.functions import (
    get_paths,
    create_spark_session,
    read_documents
)
BASE_DIR, dataset_path, output_path = get_paths()


# Create Spark Session
spark = create_spark_session("IR Project - Term Statistics")

# Read Documents
documents = read_documents(dataset_path)

# TF
documents_rdd = spark.sparkContext.parallelize(documents)


def calculate_tf(document):

    doc_id, content = document
    words = content.split()

    return [((word, doc_id), 1) for word in words]


tf_rdd = documents_rdd.flatMap(calculate_tf) \
    .reduceByKey(lambda a, b: a + b)


# DF
df_rdd = tf_rdd.map(
    lambda item: (item[0][0], 1)
).reduceByKey(lambda a, b: a + b)


# IDF
N = len(documents)

idf_rdd = df_rdd.map(
    lambda item: (
        item[0],
        math.log10(N / item[1])
    )
)

tf_results = tf_rdd.collect()
df_results = df_rdd.collect()
idf_results = idf_rdd.collect()

# Print TF Matrix

print("\n========== TERM FREQUENCY MATRIX (TF MATRIX) ==========\n")

# Get unique terms and documents
terms = sorted({word for (word, doc_id), tf in tf_results})

doc_ids = sorted(
    {doc_id for (word, doc_id), tf in tf_results},
    key=lambda x: (
        ''.join(c for c in x if not c.isdigit()).casefold(),
        int(''.join(c for c in x if c.isdigit()) or 0)
    )
)

# Create TF dictionary
tf_dict = {
    (word, doc_id): tf
    for (word, doc_id), tf in tf_results
}

# Print table header
print(f"{'Term':<25}", end="")

for doc_id in doc_ids:
    print(f"{doc_id:>8}", end="")

print("\n" + "-" * (25 + 8 * len(doc_ids)))

# Print matrix rows
for word in terms:

    print(f"{word:<25}", end="")

    for doc_id in doc_ids:
        tf = tf_dict.get((word, doc_id), 0)
        print(f"{tf:>8}", end="")

    print()


# Print DF and IDF Together
print("\n========== DF & IDF TABLE ==========\n")

df_dict = dict(df_results)
idf_dict = dict(idf_results)

print(f"{'Term':<20}{'DF':>8}{'IDF':>12}")
print("-" * 40)

for word in sorted(df_dict):

    print(
        f"{word:<20}"
        f"{df_dict[word]:>8}"
        f"{idf_dict[word]:>12.4f}"
    )

# Save TF Matrix to CSV
tf_file = os.path.join(
    output_path,
    "term_statistics.csv"
)

with open(
    tf_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    # Same columns as Terminal
    writer.writerow([
        "Term",
        *doc_ids
    ])

    for word in terms:

        row = [word]

        for doc_id in doc_ids:

            tf = tf_dict.get((word, doc_id), 0)
            row.append(tf)

        writer.writerow(row)


# Save DF and IDF to CSV
summary_file = os.path.join(
    output_path,
    "term_statistics_summary.csv"
)

with open(
    summary_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    writer.writerow([
        "Term",
        "DF",
        "IDF"
    ])

    for word in sorted(df_dict):

        writer.writerow([
            word,
            df_dict[word],
            f"{idf_dict[word]:.4f}"
        ])



print(f"\nTF saved to: {tf_file}")
print(f"DF and IDF saved to: {summary_file}")


spark.stop()