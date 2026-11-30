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

spark = create_spark_session("IR Project - Similarity")

documents = read_documents(dataset_path)
# TF
documents_rdd = spark.sparkContext.parallelize(documents)

tf_rdd = documents_rdd.flatMap(
    lambda doc: [
        ((word, doc[0]), 1)
        for word in doc[1].split()
    ]
).reduceByKey(lambda a, b: a + b)
# DF
df_rdd = tf_rdd.map(
    lambda item: (item[0][0], 1)
).reduceByKey(lambda a, b: a + b)
N = len(documents)
df_dict = dict(df_rdd.collect())
idf_dict = {
    word: math.log10(N / df)
    for word, df in df_dict.items()
}
# TF-IDF Matrix
tfidf_data = tf_rdd.collect()
tfidf_matrix = {}

for (word, doc_id), tf in tfidf_data:
    weighted_tf = 1 + math.log10(tf)
    idf = idf_dict[word]
    score = weighted_tf * idf

    if doc_id not in tfidf_matrix:
        tfidf_matrix[doc_id] = {}

    tfidf_matrix[doc_id][word] = score
# Normalization
normalized_matrix = {}

for doc_id, vector in tfidf_matrix.items():

    length = math.sqrt(
        sum(value ** 2 for value in vector.values())
    )

    if length == 0:
        normalized_matrix[doc_id] = {}
    else:
        normalized_matrix[doc_id] = {
            word: value / length
            for word, value in vector.items()
        }

# ==========================================
# COSINE SIMILARITY
# ==========================================

def calculate_similarity(query, matched_documents):

    words = query.lower().split()

    query_tf = {}

    for word in words:
        query_tf[word] = query_tf.get(word, 0) + 1

    query_vector = {}

    for word, tf in query_tf.items():

        if word in idf_dict:

            weighted_tf = 1 + math.log10(tf)

            query_vector[word] = (
                weighted_tf * idf_dict[word]
            )

    query_length = math.sqrt(
        sum(value ** 2 for value in query_vector.values())
    )

    if query_length == 0:
        return query_length, [], []

    normalized_query = {
        word: value / query_length
        for word, value in query_vector.items()
    }

    query_details = []

    for word, tf in query_tf.items():

        weighted_tf = 1 + math.log10(tf)

        query_tfidf = query_vector.get(word, 0)

        normalized_weight = normalized_query.get(word, 0)

        query_details.append((
            word,
            weighted_tf,
            query_tfidf,
            normalized_weight
        ))

    scores = []

    for doc_id in matched_documents:

        doc_vector = normalized_matrix.get(doc_id, {})

        similarity = sum(
            normalized_query.get(word, 0) * value
            for word, value in doc_vector.items()
        )

        scores.append((doc_id, similarity))

    scores.sort(
        key=lambda x: (-x[1], x[0].casefold())
    )

    return query_length, query_details, scores


# ==========================================
# MATCHING FUNCTIONS
# ==========================================

documents_dict = {
    doc_id: content.lower().split()
    for doc_id, content in documents
}


def phrase_matches(phrase):

    terms = phrase.lower().split()

    matched = []

    for doc_id, words in documents_dict.items():

        for i in range(len(words) - len(terms) + 1):

            if words[i:i + len(terms)] == terms:

                matched.append(doc_id)
                break

    return matched


def contains_all_terms(doc_id, terms):

    words = documents_dict[doc_id]

    return all(term in words for term in terms)


# ==========================================
# TEST QUERIES
# ==========================================

query_definitions = [

    {
        "type": "Phrase Query",
        "display": 'machine learning',
        "vector_query": "machine learning",
        "matched": phrase_matches("machine learning")
    },

    {
        "type": "Phrase Query",
        "display": 'data science',
        "vector_query": "data science",
        "matched": phrase_matches("data science")
    },

    {
        "type": "Boolean AND Query",
        "display": 'machine learning AND data science',
        "vector_query": "machine learning data science",
        "matched": [
            doc_id
            for doc_id in documents_dict
            if (
                contains_all_terms(
                    doc_id, ["machine", "learning"]
                )
                and
                contains_all_terms(
                    doc_id, ["data", "science"]
                )
            )
        ]
    },

    {
        "type": "Boolean AND NOT Query",
        "display": 'machine learning AND NOT data science',
        "vector_query": "machine learning",
        "matched": [
            doc_id
            for doc_id in documents_dict
            if (
                contains_all_terms(
                    doc_id, ["machine", "learning"]
                )
                and not contains_all_terms(
                    doc_id, ["data", "science"]
                )
            )
        ]
    }
]



# ==========================================
# DISPLAY AND COLLECT RESULTS
# ==========================================

all_results = []

for item in query_definitions:

    query_type = item["type"]
    display_query = item["display"]
    vector_query = item["vector_query"]
    matched_documents = item["matched"]

    print(
        f'\n========== SIMILARITY FOR '
        f'{query_type.upper()}: "{display_query}" ==========\n'
    )

    query_length, query_details, scores = calculate_similarity(
        vector_query,
        matched_documents
    )

    print(f"Query vector length = {query_length:.6f}\n")

    all_results.append([
        f'SIMILARITY FOR {query_type.upper()}: "{display_query}"',
        "",
        "",
        ""
    ])

    all_results.append([
        f"Query Vector Length = {query_length:.6f}",
        "",
        "",
        ""
    ])

    # Query Terms Table

    print(
        f"{'Query Term':<16}"
        f"{'Weighted TF':<17}"
        f"{'Query TF-IDF':<17}"
        f"{'Normalized Query Weight'}"
    )

    print("-" * 75)

    all_results.append([
        "Query Term",
        "Weighted TF",
        "Query TF-IDF",
        "Normalized Query Weight"
    ])

    for word, weighted_tf, query_tfidf, normalized_weight in query_details:

        print(
            f"{word:<16}"
            f"{weighted_tf:<17.4f}"
            f"{query_tfidf:<17.4f}"
            f"{normalized_weight:.4f}"
        )

        all_results.append([
            word,
            f"{weighted_tf:.4f}",
            f"{query_tfidf:.4f}",
            f"{normalized_weight:.4f}"
        ])

    # Matched Documents Table

    print("\nMatched Documents:\n")

    print(
        f"{'Matched Document':<25}"
        f"{'Similarity'}"
    )

    print("-" * 40)

    all_results.append([
        "",
        "",
        "",
        ""
    ])

    all_results.append([
        "Matched Document",
        "Similarity",
        "",
        ""
    ])

    if not scores:

        print("No matching documents found.")

        all_results.append([
            "No matching documents found.",
            "",
            "",
            ""
        ])

    for doc_id, score in scores:

        print(f"{doc_id:<25}{score:.4f}")

        all_results.append([
            doc_id,
            f"{score:.4f}",
            "",
            ""
        ])

    # Ranking

    if scores:

        ranking = " > ".join(
            doc_id for doc_id, score in scores
        )

        print(
            f"\nRanking (highest similarity first): {ranking}"
        )

        all_results.append([
            f"Ranking (highest similarity first): {ranking}",
            "",
            "",
            ""
        ])


# ==========================================
# SAVE CSV
# ==========================================

csv_file = os.path.join(
    output_path,
    "similarity.csv"
)

with open(
    csv_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    writer.writerow([
        "Similarity Results",
        "Value",
        "Query TF-IDF",
        "Normalized Query Weight"
    ])

    writer.writerows(all_results)

print(f"\nSimilarity Results saved to: {csv_file}")
spark.stop()