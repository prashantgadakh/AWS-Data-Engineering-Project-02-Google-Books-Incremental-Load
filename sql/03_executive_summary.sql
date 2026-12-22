-- One-row executive snapshot. Aggregate before joining to avoid fan-out.
WITH overall AS (
    SELECT * FROM google_books_incremental_gold_db.overall_book_summary
), daily AS (
    SELECT sum(input_records) AS extracted_records,
           sum(invalid_records) AS rejected_records,
           sum(total_duplicates) AS removed_duplicates,
           sum(new_books) AS added_books, count(*) AS batch_count
    FROM google_books_incremental_gold_db.daily_ingestion_summary
), top_author AS (
    SELECT author_name, total_books
    FROM google_books_incremental_gold_db.author_summary
    ORDER BY total_books DESC, author_name LIMIT 1
), top_category AS (
    SELECT category, total_books
    FROM google_books_incremental_gold_db.category_summary
    ORDER BY total_books DESC, category LIMIT 1
), top_publisher AS (
    SELECT publisher, total_books
    FROM google_books_incremental_gold_db.publisher_summary
    ORDER BY total_books DESC, publisher LIMIT 1
)
SELECT o.total_books, o.total_authors, o.total_categories,
       o.total_publishers, o.rated_books, o.average_book_rating,
       d.batch_count, d.extracted_records, d.rejected_records,
       d.removed_duplicates, d.added_books,
       a.author_name AS top_author, a.total_books AS top_author_books,
       c.category AS top_category, c.total_books AS top_category_books,
       p.publisher AS top_publisher, p.total_books AS top_publisher_books
FROM overall o CROSS JOIN daily d
LEFT JOIN top_author a ON true
LEFT JOIN top_category c ON true
LEFT JOIN top_publisher p ON true;
