import rpyc
import string
import re
from collections import defaultdict

class MapReduceService(rpyc.Service):
    """RPyC service for MapReduce operations"""

    def exposed_map(self, text_chunk):
        """
        Map step: tokenize and count words in text chunk.
        Returns a dictionary of word -> count for this chunk.
        """
        print(f"[MAP] Processing chunk of {len(text_chunk)} characters")

        # Tokenize: convert to lowercase and extract words
        # Remove punctuation and split on whitespace
        text_lower = text_chunk.lower()
        # Keep only alphabetic characters and spaces
        text_clean = re.sub(r'[^a-z\s]', ' ', text_lower)
        words = text_clean.split()

        # Count words in this chunk
        word_counts = defaultdict(int)
        for word in words:
            if word:  # Skip empty strings
                word_counts[word] += 1

        result = dict(word_counts)
        print(f"[MAP] Completed. Found {len(result)} unique words, {sum(result.values())} total words")

        return result

    def exposed_reduce(self, grouped_items):
        """
        Reduce step: sum counts for a subset of words.
        grouped_items is a dict where keys are words and values are lists of counts.
        Returns a dictionary of word -> total_count.
        """
        print(f"[REDUCE] Processing {len(grouped_items)} unique words")

        reduced_counts = {}
        for word, counts_list in grouped_items.items():
            # Sum all counts for this word
            total = sum(counts_list)
            reduced_counts[word] = total

        print(f"[REDUCE] Completed. Reduced {len(reduced_counts)} words")

        return reduced_counts

if __name__ == "__main__":
    from rpyc.utils.server import ThreadedServer
    import sys

    port = 18861
    if len(sys.argv) > 1:
        port = int(sys.argv[1])

    print(f"Starting MapReduce worker on port {port}")
    t = ThreadedServer(MapReduceService, port=port, protocol_config={"allow_public_attrs": True})
    print(f"Worker ready and listening on port {port}")
    t.start()
