import os
import sys
import csv
import math
sys.path.insert(0,
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logic.functions import (
    get_paths,
    create_spark_session,
    read_documents
)

BASE_DIR, dataset_path, output_path = get_paths()

os.makedirs(output_path, exist_ok=True)

spark = create_spark_session(
    "IR Project - Boolean Queries"
)

documents = read_documents(dataset_path)
documents_dict = {
        doc_id: content.lower().split()
        for doc_id, content in documents
    }

documents_rdd = spark.sparkContext.parallelize(documents)
#tf
tf_rdd = documents_rdd.flatMap(
        lambda doc: [
            ((word, doc[0]), 1)
            for word in doc[1].lower().split()
        ]
    ).reduceByKey(
        lambda a, b: a + b
    )
#df
df_rdd = tf_rdd.map(
        lambda item: (item[0][0], 1)
    ).reduceByKey(
        lambda a, b: a + b
    )

N = len(documents)
#idf
df_dict = dict(
        df_rdd.collect()
    )

idf_dict = {
    word: math.log10(N / df)
    for word, df in df_dict.items()
    } if N > 0 else {}
#tfidf
tfidf_matrix = {}

for (word, doc_id), tf in tf_rdd.collect():

        weighted_tf = 1 + math.log10(tf)

        idf = idf_dict[word]

        tfidf = weighted_tf * idf

        if doc_id not in tfidf_matrix:
            tfidf_matrix[doc_id] = {}

        tfidf_matrix[doc_id][word] = tfidf

    #NORMALIZATION
normalized_docs = {}

for doc_id, weights in tfidf_matrix.items():

        vector_length = math.sqrt(
            sum(
                value ** 2
                for value in weights.values()
            )
        )

        if vector_length == 0:

            normalized_docs[doc_id] = {}

        else:

            normalized_docs[doc_id] = {
                word: value / vector_length
                for word, value in weights.items()
            }
    #COSINE SIMILARITY

def calculate_similarity(query):

        query_terms = query.lower().split()

        query_tf = {}

        for term in query_terms:

            query_tf[term] = (
                query_tf.get(term, 0) + 1
            )
        query_vector = {}

        for term, tf in query_tf.items():

            if term in idf_dict:

                weighted_tf = 1 + math.log10(tf)

                query_vector[term] = (
                    weighted_tf * idf_dict[term]
                )

        query_length = math.sqrt(
            sum(
                value ** 2
                for value in query_vector.values()
            )
        )

        if query_length == 0:
            return {}

        normalized_query = {
            term: value / query_length
            for term, value in query_vector.items()
        }

        scores = {}

        for doc_id, doc_vector in normalized_docs.items():

            score = sum(
                normalized_query.get(term, 0)
                * doc_vector.get(term, 0)
                for term in normalized_query
            )

            scores[doc_id] = score

        return scores
    #BOOLEAN QUERY FUNCTION
def contains_all_terms(doc_id, terms):

        words = documents_dict[doc_id]

        return all(
            term in words
            for term in terms
        )
#BOOLEAN QUERY 1

query1_results = []

for doc_id in documents_dict:

        if (
            contains_all_terms(
                doc_id,
                ["machine", "learning"]
            )
            and
            contains_all_terms(
                doc_id,
                ["data", "science"]
            )
        ):

            query1_results.append(doc_id)
#BOOLEAN QUERY 2

query2_results = []

for doc_id in documents_dict:

        has_machine_learning = contains_all_terms(
            doc_id,
            ["machine", "learning"]
        )

        has_data_science = contains_all_terms(
            doc_id,
            ["data", "science"]
        )

        if (
            has_machine_learning
            and not has_data_science
        ):

            query2_results.append(doc_id)
    #RANKING RESULTS
def rank_results(results, query):

        scores = calculate_similarity(query)

        ranked = [
            (doc_id, scores.get(doc_id, 0))
            for doc_id in results
        ]

        return sorted(
    ranked,
    key=lambda item: (-item[1], item[0].casefold())
)


# ==========================================
# DISPLAY AND COLLECT RESULTS
# ==========================================

print("\n========== BOOLEAN QUERY RESULTS ==========\n")

# Query 1: Boolean AND

query1_label = "machine learning AND data science"

print('Boolean AND: "machine learning AND data science"')

query1_expected = [
    doc_id
    for doc_id, score in rank_results(
        query1_results,
        "machine learning data science"
    )
]

print(
    "Expected intersection: "
    + ", ".join(query1_expected)
)


# Query 2: Boolean AND NOT

query2_label = "machine learning AND NOT data science"

print(
    '\nBoolean AND NOT: '
    '"machine learning AND NOT data science"'
)

query2_expected = sorted(
    query2_results,
    key=lambda x: int(x[1:])
)

print(
    "Expected result (documents containing the first "
    "phrase but not the second): "
    + ", ".join(query2_expected)
)


# ==========================================
# SAVE RESULTS TO CSV
# ==========================================

csv_file = os.path.join(
    output_path,
    "boolean_queries.csv"
)

with open(
    csv_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    writer.writerow([
        "Query",
        "Expected Result"
    ])

    writer.writerow([
        query1_label,
        ", ".join(query1_expected)
    ])

    writer.writerow([
        query2_label,
        ", ".join(query2_expected)
    ])


print(f"\nBoolean queries saved to: {csv_file}")

spark.stop()