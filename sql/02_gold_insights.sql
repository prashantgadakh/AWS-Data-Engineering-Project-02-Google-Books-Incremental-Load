SELECT * FROM google_books_incremental_gold_db.overall_book_summary;
SELECT * FROM google_books_incremental_gold_db.author_summary
ORDER BY total_books DESC, author_name LIMIT 10;
SELECT * FROM google_books_incremental_gold_db.category_summary
ORDER BY total_books DESC, category LIMIT 10;
SELECT * FROM google_books_incremental_gold_db.publisher_summary
ORDER BY total_books DESC, publisher LIMIT 10;
SELECT * FROM google_books_incremental_gold_db.daily_ingestion_summary
ORDER BY ingestion_date;

-- Invariant: raw input = invalid + both kinds of duplicates + new.
SELECT * FROM google_books_incremental_gold_db.daily_ingestion_summary
WHERE input_records <> invalid_records + total_duplicates + new_books;

-- One row per completed batch; compare zero-new days using LEFT JOIN.
WITH actual AS (
    SELECT CAST(ingestion_date AS varchar) AS day, count(*) AS n
    FROM google_books_incremental_silver_db.books GROUP BY 1
)
SELECT d.ingestion_date, d.new_books, coalesce(a.n,0) AS actual_books,
       d.new_books = coalesce(a.n,0) AS matches
FROM google_books_incremental_gold_db.daily_ingestion_summary d
LEFT JOIN actual a ON d.ingestion_date=a.day
ORDER BY d.ingestion_date;

SELECT g.total_books, s.total_books AS silver_books,
       g.total_books=s.total_books AS matches
FROM google_books_incremental_gold_db.overall_book_summary g
CROSS JOIN (SELECT count(*) AS total_books
            FROM google_books_incremental_silver_db.books) s;
