-- Preaggregate each bridge to one row per book; never join both raw bridges.
WITH authors AS (
  SELECT book_id, array_join(array_sort(array_agg(DISTINCT author_name)), ', ')
    AS authors FROM google_books_incremental_silver_db.book_authors GROUP BY 1
), categories AS (
  SELECT book_id, array_join(array_sort(array_agg(DISTINCT category)), ', ')
    AS categories FROM google_books_incremental_silver_db.book_categories GROUP BY 1
)
SELECT b.book_id, b.title, b.publisher, a.authors, c.categories,
       b.average_rating, b.ratings_count, b.page_count, b.ingestion_date
FROM google_books_incremental_silver_db.books b
LEFT JOIN authors a ON b.book_id=a.book_id
LEFT JOIN categories c ON b.book_id=c.book_id
ORDER BY b.ratings_count DESC NULLS LAST, b.book_id;
