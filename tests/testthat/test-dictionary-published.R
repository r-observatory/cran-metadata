# dictionary.csv against the metadata.db that scripts/update.R writes.
if (!exists("read_dictionary", mode = "function")) {
  source(normalizePath(file.path("..", "..", "scripts", "dictionary.R")))
}
.dictionary_csv <- normalizePath(file.path("..", "..", "dictionary.csv"), mustWork = FALSE)

# Columns without a description until their meaning is settled, and why.
.undescribed <- c(
  cran_check_deadlines.archived_on =
    "never filled here; the README says the merge fills it, and the merge does not",
  package_news.news_text =
    "meant as the first version section of NEWS, but the text often ends after its heading"
)

test_that("the run publishes a description of every table and column", {
  dir <- withr::local_tempdir()
  r <- .run_update(dir, .cran_fixture())
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  rows <- read_dictionary(.dictionary_csv)
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "metadata.db"))
  withr::defer(DBI::dbDisconnect(con))
  expect_equal(dictionary_problems(con, rows),
               paste(names(.undescribed), "has no description"))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_equal(m$tables$data_dictionary, nrow(rows))
  expect_false("data_dictionary" %in% names(m$state_tables))
  expect_true(sprintf("| data_dictionary | %d |", nrow(rows)) %in%
                readLines(file.path(dir, "release_notes.md")))
})

test_that("a dictionary that cannot be read is a warning, and the last one stays", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture())$status, 0L)
  file.remove(file.path(dir, "manifest.json"))
  repo <- withr::local_tempdir()
  file.copy(dirname(.update_script), repo, recursive = TRUE)
  writeLines('"table_name","description"', file.path(repo, "dictionary.csv"))
  r <- .run_update(dir, .cran_fixture(), script = file.path(repo, "scripts", "update.R"))
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_true(any(grepl("^::warning::data_dictionary not written: .*no column", r$out)))
  expect_true(file.exists(file.path(dir, "manifest.json")))
  expect_gt(.db_query(dir, "SELECT COUNT(*) AS n FROM data_dictionary")$n, 0)
  expect_true("| data_dictionary | 0 |" %in% readLines(file.path(dir, "release_notes.md")))
})
