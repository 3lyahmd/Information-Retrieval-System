
import os
import sys
import csv
import math

sys.path.insert(
    0,
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)

from logic.functions import (
    get_paths,
    create_spark_session,
    read_documents
)

# ==========================================
# 1. PATHS
# ==========================================

BASE_DIR, dataset_path, output_path = get_paths()

# ==========================================
# 2. CREATE SPARK SESSION
# ==========================================

spark = create_spark_session("IR Project - TF-IDF")

# ==========================================
# 3. READ DOCUMENTS
# ==========================================

documents = read_documents(dataset_path)

documents_rdd = spark.sparkContext.parallelize(documents)

# ==========================================
# 4. TERM FREQUENCY (TF)
# ==========================================

def calculate_tf(document):

    doc_id, content = document
    words = content.split()

    return [
        ((word, doc_id), 1)
        for word in words
    ]


tf_rdd = documents_rdd.flatMap(calculate_tf) \
    .reduceByKey(lambda a, b: a + b)

# ==========================================
# 5. DOCUMENT FREQUENCY (DF)
# ==========================================

df_rdd = tf_rdd.map(
    lambda item: (item[0][0], 1)
).reduceByKey(lambda a, b: a + b)

# ==========================================
# 6. INVERSE DOCUMENT FREQUENCY (IDF)
# ==========================================

N = len(documents)

idf_dict = dict(
    df_rdd.map(
        lambda item: (
            item[0],
            math.log10(N / item[1])
        )
    ).collect()
)

# ==========================================
# 7. TF-IDF
# ==========================================


tf_results = tf_rdd.collect()

# ==========================================
# 7. WEIGHTED TF MATRIX
# ==========================================

weighted_tf_matrix = {}

for (word, doc_id), tf in tf_results:

    weighted_tf = 1 + math.log10(tf)

    if doc_id not in weighted_tf_matrix:
        weighted_tf_matrix[doc_id] = {}

    weighted_tf_matrix[doc_id][word] = weighted_tf

sorted_doc_ids = sorted(
    weighted_tf_matrix,
    key=lambda x: x.casefold()
)

# Print Weighted TF Matrix
print("\n========== WEIGHTED TF MATRIX ==========\n")

all_terms = sorted({
    word
    for weights in weighted_tf_matrix.values()
    for word in weights
})

print(f"{'Term':<16}", end="")

for doc_id in sorted_doc_ids:
    print(f"{doc_id:>6}", end="")

print("\n" + "-" * (16 + 6 * len(sorted_doc_ids)))

for word in all_terms:

    print(f"{word:<16}", end="")

    for doc_id in sorted_doc_ids:

        value = weighted_tf_matrix[doc_id].get(word, 0)

        print(f"{value:>6.2f}", end="")

    print()


# ==========================================
# 8. TF-IDF
# ==========================================

tfidf_matrix = {}

for (word, doc_id), tf in tf_results:

    weighted_tf = weighted_tf_matrix[doc_id][word]

    tfidf = weighted_tf * idf_dict[word]

    if doc_id not in tfidf_matrix:
        tfidf_matrix[doc_id] = {}

    tfidf_matrix[doc_id][word] = tfidf

for (word, doc_id), tf in tf_results:

    weighted_tf = 1 + math.log10(tf)

    tfidf = weighted_tf * idf_dict[word]

    if doc_id not in tfidf_matrix:
        tfidf_matrix[doc_id] = {}

    tfidf_matrix[doc_id][word] = tfidf


# Sort documents alphabetically by their actual IDs
sorted_doc_ids = sorted(
    tfidf_matrix,
    key=lambda x: x.casefold()
)


# ==========================================
# 8. PRINT TF-IDF MATRIX
# ==========================================

print("\n========== TF-IDF MATRIX ==========\n")

all_terms = sorted({
    word
    for weights in tfidf_matrix.values()
    for word in weights
})

print(f"{'Term':<16}", end="")

for doc_id in sorted_doc_ids:
    print(f"{doc_id:>8}", end="")

print("\n" + "-" * (16 + 8 * len(sorted_doc_ids)))

for word in all_terms:

    print(f"{word:<16}", end="")

    for doc_id in sorted_doc_ids:

        value = tfidf_matrix[doc_id].get(word, 0)

        print(f"{value:>8.4f}", end="")

    print()


# ==========================================
# 9. SAVE TF-IDF MATRIX TO CSV
# ==========================================

tfidf_file = os.path.join(
    output_path,
    "tfidf.csv"
)

with open(
    tfidf_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    # Same columns as Terminal
    writer.writerow([
        "Term",
        *sorted_doc_ids
    ])

    # Same rows as Terminal
    for word in all_terms:

        row = [word]

        for doc_id in sorted_doc_ids:

            value = tfidf_matrix[doc_id].get(word, 0)

            row.append(f"{value:.4f}")

        writer.writerow(row)

# ==========================================
# 10. CALCULATE VECTOR LENGTHS
# ==========================================

vector_lengths = {}

for doc_id, weights in tfidf_matrix.items():

    vector_lengths[doc_id] = math.sqrt(
        sum(
            value ** 2
            for value in weights.values()
        )
    )


# Print Document Vector Lengths

print("\n========== DOCUMENT VECTOR LENGTHS ==========\n")

print(f"{'Document':<16}{'Vector Length':>16}")
print("-" * 32)

for doc_id in sorted_doc_ids:

    print(
        f"{doc_id:<16}"
        f"{vector_lengths[doc_id]:>16.4f}"
    )


# ==========================================
# 11. NORMALIZATION
# ==========================================

normalized_tfidf = {}

for doc_id, weights in tfidf_matrix.items():

    vector_length = vector_lengths[doc_id]

    if vector_length > 0:

        normalized_tfidf[doc_id] = {
            word: value / vector_length
            for word, value in weights.items()
        }

    else:

        normalized_tfidf[doc_id] = {
            word: 0.0
            for word in weights
        }

# ==========================================
# 12. PRINT NORMALIZED TF-IDF MATRIX
# ==========================================

print("\n========== NORMALIZED TF-IDF MATRIX ==========\n")

all_terms = sorted({
    word
    for weights in normalized_tfidf.values()
    for word in weights
})

print(f"{'Term':<16}", end="")

for doc_id in sorted_doc_ids:
    print(f"{doc_id:>6}", end="")

print("\n" + "-" * (16 + 6 * len(sorted_doc_ids)))

for word in all_terms:

    print(f"{word:<16}", end="")

    for doc_id in sorted_doc_ids:

        value = normalized_tfidf[doc_id].get(word, 0)

        print(f"{value:>6.2f}", end="")

    print()


# ==========================================
# 13. SAVE NORMALIZED TF-IDF MATRIX TO CSV
# ==========================================

normalized_file = os.path.join(
    output_path,
    "normalized_tfidf.csv"
)

with open(
    normalized_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    # Header: Term + Documents
    writer.writerow([
        "Term",
        *sorted_doc_ids
    ])

    # Matrix rows
    for word in all_terms:

        row = [word]

        for doc_id in sorted_doc_ids:

            value = normalized_tfidf[doc_id].get(word, 0)

            row.append(f"{value:.2f}")

        writer.writerow(row)


# ==========================================
# 14. FINISH
# ==========================================

print(f"\nTF-IDF saved to: {tfidf_file}")

print(
    f"Normalized TF-IDF saved to: "
    f"{normalized_file}"
)

spark.stop()