import os
import sys
import csv
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logic.functions import (
    get_paths,
    create_spark_session,
    read_documents
)

# Paths
BASE_DIR, dataset_path, output_path = get_paths()

# Create Spark Session
spark = create_spark_session("IR Project - Phrase Queries")

# Read Documents
documents = read_documents(dataset_path)

# Build Positional Index
documents_rdd = spark.sparkContext.parallelize(documents)

def get_positions(document):

    doc_id, content = document
    words = content.split()

    return [
        (word, (doc_id, position))
        for position, word in enumerate(words, start=1)
    ]

positional_rdd = documents_rdd.flatMap(get_positions)

index_rdd = positional_rdd.groupByKey().mapValues(list)

index_data = index_rdd.collect()

# Convert to Dictionary
positional_index = {}

for word, postings in index_data:

    positional_index[word] = {}

    for doc_id, position in postings:

        if doc_id not in positional_index[word]:
            positional_index[word][doc_id] = []

        positional_index[word][doc_id].append(position)

# Phrase Search Function
def phrase_search(phrase):

    terms = phrase.lower().split()

    if len(terms) < 2:
        return {}

    if any(term not in positional_index for term in terms):
        return {}

    results = {}

    first_term = terms[0]

    for doc_id, positions in positional_index[first_term].items():

        matching_positions = []

        for position in positions:

            match = True

            for i in range(1, len(terms)):

                next_term = terms[i]

                if (
                    next_term not in positional_index
                    or doc_id not in positional_index[next_term]
                    or position + i not in positional_index[next_term][doc_id]
                ):

                    match = False
                    break

            if match:
                matching_positions.append(position)

        if matching_positions:
            results[doc_id] = matching_positions

    return results

# ==========================================
# TESTING AND PRINT PHRASE QUERY RESULTS
# ==========================================

queries = [
    "machine learning",
    "data science"
]

all_results = []

for query in queries:

    print(f'\n========== PHRASE QUERY: "{query}" ==========\n')

    results = phrase_search(query)

    if not results:
        print("No matching documents found.")
        continue

    print(
        f"{'Matched Document':<22}"
        f"{'Starting Positions':<25}"
        f"{'Phrase Token Ranges'}"
    )

    print("-" * 65)

    for doc_id in sorted(results, key=lambda x: x.casefold()):

        positions = sorted(results[doc_id])

        # Calculate phrase token ranges
        phrase_length = len(query.split())

        starting_positions = ", ".join(
            map(str, positions)
        )

        token_ranges = ", ".join(
            f"{position}-{position + phrase_length - 1}"
            for position in positions
        )

        print(
            f"{doc_id:<22}"
            f"{starting_positions:<25}"
            f"{token_ranges}"
        )

        all_results.append([
            query,
            doc_id,
            starting_positions,
            token_ranges
        ])


# Saving to CSV
csv_file = os.path.join(output_path, "phrase_queries.csv")

with open(
    csv_file,
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    # Same table structure as Terminal
    writer.writerow([
        "PHRASE QUERY",
        "Matched Document",
        "Starting Positions",
        "Phrase Token Ranges"
    ])

    current_query = None

    for row in all_results:

        query, doc_id, positions, token_ranges = row

        # Add query name only on the first row of each group
        if query != current_query:

            writer.writerow([
                query,
                doc_id,
                positions,
                f'="{token_ranges}"'
            ])

            current_query = query

        else:

            writer.writerow([
                "",
                doc_id,
                positions,
                f'="{token_ranges}"'
            ])

print(f"\nPhrase Query Results saved to: {csv_file}")


spark.stop()