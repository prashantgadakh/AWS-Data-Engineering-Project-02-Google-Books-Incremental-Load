-- Run each statement separately in Athena, data source AwsDataCatalog.
SHOW DATABASES;
SHOW TABLES IN google_books_incremental_bronze_db;
SHOW TABLES IN google_books_incremental_silver_db;
SHOW TABLES IN google_books_incremental_gold_db;

DESCRIBE google_books_incremental_bronze_db.google_books;
DESCRIBE google_books_incremental_silver_db.books;
SHOW PARTITIONS google_books_incremental_silver_db.books;

SELECT ingestion_date, count(*) AS new_books
FROM google_books_incremental_silver_db.books
GROUP BY ingestion_date ORDER BY ingestion_date;

SELECT count(*) AS total_rows, count(DISTINCT book_id) AS unique_books
FROM google_books_incremental_silver_db.books;

-- Expect zero rows.
SELECT book_id, count(*) AS occurrences
FROM google_books_incremental_silver_db.books
GROUP BY book_id HAVING count(*) > 1;

SELECT count(*) AS invalid_required
FROM google_books_incremental_silver_db.books
WHERE book_id IS NULL OR title IS NULL;

SELECT a.book_id
FROM google_books_incremental_silver_db.book_authors a
LEFT JOIN google_books_incremental_silver_db.books b ON a.book_id=b.book_id
WHERE b.book_id IS NULL;

SELECT c.book_id
FROM google_books_incremental_silver_db.book_categories c
LEFT JOIN google_books_incremental_silver_db.books b ON c.book_id=b.book_id
WHERE b.book_id IS NULL;

SELECT book_id, author_name, count(*) AS occurrences
FROM google_books_incremental_silver_db.book_authors
GROUP BY book_id, author_name HAVING count(*) > 1;

SELECT book_id, category, count(*) AS occurrences
FROM google_books_incremental_silver_db.book_categories
GROUP BY book_id, category HAVING count(*) > 1;
