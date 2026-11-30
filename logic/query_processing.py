
import os
import sys
import csv
import math
import re
sys.path.insert(
    0,
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)

from logic.functions import (
    get_paths,
    create_spark_session,
    read_documents
)


BASE_DIR, dataset_path, output_path = get_paths()
os.makedirs(output_path, exist_ok=True)


class QueryProcessor:
    def __init__(self, selected_dataset=None):

        self.dataset_path = selected_dataset or dataset_path

        self.spark = None

        self.documents = []
        self.documents_dict = {}
        self.positional_index = {}

        self.idf_dict = {}
        self.normalized_docs = {}

        self.load_data()

    def load_data(self):

        self.spark = create_spark_session(
            "IR Project - GUI Query Processing"
        )
        print("DEBUG: Spark Session created", flush=True)
        self.documents = read_documents(self.dataset_path)

        if not self.documents:
            raise ValueError(
                "No TXT documents found in the dataset."
            )

        self.documents_dict = {
            doc_id: content.lower().split()
            for doc_id, content in self.documents
        }

        documents_rdd = self.spark.sparkContext.parallelize(
            self.documents
        )

        def get_positions(document):

            doc_id, content = document

            return [
                (word, (doc_id, position))
                for position, word in enumerate(
                    content.lower().split(),
                    start=1
                )
            ]

        positional_rdd = documents_rdd.flatMap(get_positions)

        index_rdd = positional_rdd.groupByKey().mapValues(list)

        for word, postings in index_rdd.collect():

            self.positional_index[word] = {}

            for doc_id, position in postings:

                self.positional_index[word].setdefault(
                    doc_id, []
                ).append(position)

        tf_rdd = documents_rdd.flatMap(
            lambda doc: [
                ((word, doc[0]), 1)
                for word in doc[1].lower().split()
            ]
        ).reduceByKey(
            lambda a, b: a + b
        )

        df_rdd = tf_rdd.map(
            lambda item: (item[0][0], 1)
        ).reduceByKey(
            lambda a, b: a + b
        )

        number_of_documents = len(self.documents)

        df_dict = dict(df_rdd.collect())

        self.idf_dict = {
         word: math.log10(number_of_documents / df)
            for word, df in df_dict.items()
        } if number_of_documents > 0 else {}

        tfidf_data = tf_rdd.collect()

        tfidf_matrix = {}

        for (word, doc_id), tf in tfidf_data:

            weighted_tf = 1 + math.log10(tf)

            score = weighted_tf * self.idf_dict[word]

            tfidf_matrix.setdefault(doc_id, {})[word] = score

        for doc_id, vector in tfidf_matrix.items():

            length = math.sqrt(
                sum(value ** 2 for value in vector.values())
            )

            if length == 0:
                self.normalized_docs[doc_id] = {}
            else:
                self.normalized_docs[doc_id] = {
                    word: value / length
                    for word, value in vector.items()
                }

    def calculate_similarity(self, query):

        query_terms = query.lower().split()

        query_tf = {}

        for term in query_terms:
            query_tf[term] = query_tf.get(term, 0) + 1

        query_vector = {}

        for term, tf in query_tf.items():

            if term in self.idf_dict:

                weighted_tf = 1 + math.log10(tf)

                query_vector[term] = (
                    weighted_tf * self.idf_dict[term]
                )

        query_length = math.sqrt(
            sum(value ** 2 for value in query_vector.values())
        )

        if query_length == 0:
            return {}

        normalized_query = {
            term: value / query_length
            for term, value in query_vector.items()
        }

        scores = {}

        for doc_id, doc_vector in self.normalized_docs.items():

            score = sum(
                normalized_query.get(term, 0) *
                doc_vector.get(term, 0)
                for term in normalized_query
            )

            scores[doc_id] = score

        return scores

    def rank_results(self, results, query):

        scores = self.calculate_similarity(query)

        ranked = [
            (doc_id, scores.get(doc_id, 0))
            for doc_id in results
        ]

        return sorted(
            ranked,
            key=lambda item: (-item[1], item[0].casefold())
        )

    def term_search(self, term):

        term = term.lower().strip()

        if not term or len(term.split()) != 1:
            return []

        if term not in self.positional_index:
            return []

        return sorted(
            self.positional_index[term].keys(),
            key=lambda doc_id: doc_id.casefold()
        )

    def phrase_search(self, phrase):

        terms = phrase.lower().split()

        if len(terms) < 2:
            return {}

        if any(
            term not in self.positional_index
            for term in terms
        ):
            return {}

        results = {}

        for doc_id, positions in self.positional_index[
            terms[0]
        ].items():

            matching_positions = []

            for position in positions:

                if all(
                    doc_id in self.positional_index[term]
                    and position + index
                    in self.positional_index[term][doc_id]
                    for index, term in enumerate(terms[1:], start=1)
                ):

                    matching_positions.append(position)

            if matching_positions:
                results[doc_id] = matching_positions

        return results

    def boolean_search(self, query):

        query = query.strip().lower()

        if re.search(r"\s+and\s+not\s+", query):

            parts = re.split(
                r"\s+and\s+not\s+",
                query,
                maxsplit=1
            )

            if len(parts) != 2:
                return [], ""

            positive_terms = parts[0].split()
            negative_terms = parts[1].split()

            if not positive_terms or not negative_terms:
                return [], ""

            results = []

            for doc_id, words in self.documents_dict.items():

                has_positive = all(
                    term in words for term in positive_terms
                )

                has_negative = all(
                    term in words for term in negative_terms
                )

                if has_positive and not has_negative:
                    results.append(doc_id)

            return results, " ".join(positive_terms)

        if re.search(r"\s+and\s+", query):

            parts = re.split(
                r"\s+and\s+",
                query,
                maxsplit=1
            )

            if len(parts) != 2:
                return [], ""

            left_terms = parts[0].split()
            right_terms = parts[1].split()

            if not left_terms or not right_terms:
                return [], ""

            all_terms = left_terms + right_terms

            results = []

            for doc_id, words in self.documents_dict.items():

                if all(term in words for term in all_terms):
                    results.append(doc_id)

            return results, " ".join(all_terms)

        return [], ""

    def close(self):

        if self.spark is not None:

            self.spark.stop()
            self.spark = None


# ==========================================
# COMMAND LINE INTERFACE
# ==========================================

if __name__ == "__main__":

    processor = None

    try:

        processor = QueryProcessor()

        print(
            f"\nLoaded {len(processor.documents)} documents successfully."
        )

        all_results = []

        while True:

            print("\n" + "=" * 55)
            print("          INFORMATION RETRIEVAL SYSTEM")
            print("=" * 55)

            print("1. Term Search")
            print("2. Phrase Search")
            print("3. Boolean Search (AND / AND NOT)")
            print("0. Exit")

            choice = input("\nSelect Query Type: ").strip()

            if choice == "0":
                break

            if choice == "1":

                query = input("Enter a term: ").strip().lower()

                results = processor.term_search(query)

                ranked = processor.rank_results(results, query)

                for doc_id, score in ranked:

                    print(f"{doc_id}: {score:.4f}")

                    all_results.append([
                        "Term Search", query, doc_id,
                        round(score, 6), ""
                    ])

            elif choice == "2":

                query = input("Enter a phrase: ").strip().lower()

                results = processor.phrase_search(query)

                ranked = processor.rank_results(
                    list(results.keys()), query
                )

                for doc_id, score in ranked:

                    positions = results[doc_id]

                    print(
                        f"{doc_id}: Positions = {positions} "
                        f"| Similarity = {score:.4f}"
                    )

                    all_results.append([
                        "Phrase Search", query, doc_id,
                        round(score, 6),
                        " ".join(map(str, positions))
                    ])

            elif choice == "3":

                query = input("Enter Boolean Query: ").strip().lower()

                results, ranking_query = processor.boolean_search(query)

                if not ranking_query:
                    print("Invalid Boolean Query.")
                    continue

                ranked = processor.rank_results(
                    results, ranking_query
                )

                for doc_id, score in ranked:

                    print(f"{doc_id}: {score:.4f}")

                    all_results.append([
                        "Boolean Search", query, doc_id,
                        round(score, 6), ""
                    ])

            else:

                print("Invalid choice.")
                continue

        
        # Save Query Processing Results
        csv_file = os.path.join(
            output_path,
            "query_processing.csv"
        )

        with open(
            csv_file,
            "w",
            newline="",
            encoding="utf-8-sig"
        ) as file:

            writer = csv.writer(file)

            writer.writerow([
                "Query Type",
                "Query",
                "Matched Document",
                "Cosine Similarity",
                "Positions"
            ])

            current_query = None

            for row in all_results:

                query_type, query, doc_id, score, positions = row

                # Start a new query group
                if (query_type, query) != current_query:

                    writer.writerow([
                        query_type,
                        query,
                        doc_id,
                        f"{score:.4f}",
                        f'="{positions}"' if positions else ""
                    ])

                    current_query = (query_type, query)

                else:

                    writer.writerow([
                        "",
                        "",
                        doc_id,
                        f"{score:.4f}",
                        f'="{positions}"' if positions else ""
                    ])

        print(f"\nResults saved to: {csv_file}")


    finally:

        if processor is not None:
            processor.close()
