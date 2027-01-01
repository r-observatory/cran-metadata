# scripts/update.R end to end, offline.

test_that("a first run with no prior release is a cold start and lists its state tables", {
  dir <- withr::local_tempdir()
  r <- .run_update(dir, .cran_fixture())
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_true(m$cold_start)
  expect_equal(m$state_tables$check_status_history, 2L)
  expect_true(any(grepl("Cold start", readLines(file.path(dir, "release_notes.md")))))
})

test_that("a prior release with no downloaded db stops before touching anything", {
  dir <- withr::local_tempdir()
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  r <- .run_update(dir, .cran_fixture())
  expect_false(r$status == 0L)
  expect_true(any(grepl("a prior release exists but no metadata.db was downloaded", r$out)))
  expect_false(file.exists(file.path(dir, "metadata.db")))
})

test_that("a discarded db declared with COLD_START runs as a cold start", {
  dir <- withr::local_tempdir()
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  r <- .run_update(dir, .cran_fixture(), env = "COLD_START=true")
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_true(jsonlite::fromJSON(file.path(dir, "manifest.json"))$cold_start)
})

test_that("state rows lost since the prior manifest stop the run before the manifest", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture())$status, 0L)
  file.remove(file.path(dir, "manifest.json"))
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  writeLines('{"state_tables": {"check_status_history": 99}}',
             file.path(dir, "prior-manifest.json"))
  r <- .run_update(dir, .cran_fixture())
  expect_false(r$status == 0L)
  expect_true(any(grepl("check_status_history has 2 rows, the prior manifest listed 99", r$out)))
  expect_false(file.exists(file.path(dir, "manifest.json")))
})

test_that("a second run carries state and is not a cold start", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture())$status, 0L)
  file.rename(file.path(dir, "manifest.json"), file.path(dir, "prior-manifest.json"))
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  r <- .run_update(dir, .cran_fixture(status = c(pkgA = "NOTE", pkgB = "ERROR")))
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_false(m$cold_start)
  expect_equal(m$state_tables$check_status_history, 3L)
})

test_that("a run stores the checked version and flags and names them in the details", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture(check_version = c(pkgA = "1.0", pkgB = "1.9")))$status, 0L)
  got <- .db_query(dir, "SELECT package, version, flags FROM cran_check_results ORDER BY package")
  expect_equal(got$version, c("1.0", "1.9"))
  expect_equal(got$flags, c(NA, "--no-vignettes"))
  details <- .db_query(dir, "SELECT details FROM check_status_history WHERE package = 'pkgB'")$details
  entry <- jsonlite::fromJSON(details)
  expect_equal(entry$version, "1.9")
  expect_equal(entry$flags, "--no-vignettes")
  expect_equal(entry$check_name, "tests")
})

test_that("the Bounce flag becomes episodes that later runs extend and close", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture(bounce = c(pkgA = "no", pkgB = "yes")))$status, 0L)
  first <- .db_query(dir, "SELECT package, onset_known, resolved_on FROM cran_maintainer_bounces")
  expect_equal(first$package, "pkgB")
  expect_equal(first$onset_known, 0L)
  file.rename(file.path(dir, "manifest.json"), file.path(dir, "prior-manifest.json"))
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  r <- .run_update(dir, .cran_fixture(bounce = c(pkgA = "yes", pkgB = "no")))
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  got <- .db_query(dir, "SELECT package, onset_known, outcome FROM cran_maintainer_bounces
    ORDER BY package")
  expect_equal(got$package, c("pkgA", "pkgB"))
  expect_equal(got$onset_known, c(1L, 0L))
  expect_equal(got$outcome, c(NA, "cleared"))
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_equal(m$state_tables$cran_maintainer_bounces, 2L)
  notes <- readLines(file.path(dir, "release_notes.md"))
  expect_true("| cran_maintainer_bounces (new) | 1 |" %in% notes)
  expect_true("| cran_maintainer_bounces (closed) | 1 |" %in% notes)
})

test_that("a FAILURE ranks between WARNING and ERROR in the history and at a deadline", {
  dir <- withr::local_tempdir()
  fx <- .cran_fixture()
  shown <- list(onlyFailure = c("OK", "FAILURE"), warnToo = c("FAILURE", "WARNING"),
                errorToo = c("ERROR", "FAILURE"), noteOnly = c("NOTE", "OK"), fine = c("OK", "OK"))
  row <- fx$check_results[1, ]
  fx$check_results <- do.call(rbind, lapply(names(shown), function(p) {
    r <- row[c(1, 1), ]
    r$Package <- p
    r$Flavor <- c("flavor-a", "flavor-b")
    r$Status <- factor(shown[[p]], levels = levels(row$Status), ordered = TRUE)
    r
  }))
  fx$package_db <- data.frame(Package = names(shown), Version = "1.0",
                              Deadline = as.character(Sys.Date() + 14), Bounce = "no", URL = NA,
                              BugReports = NA, stringsAsFactors = FALSE)
  r <- .run_update(dir, fx)
  expect_equal(r$status, 0L)
  want <- c(errorToo = "ERROR", fine = "OK", noteOnly = "NOTE", onlyFailure = "FAILURE", warnToo = "FAILURE")
  history <- .db_query(dir, "SELECT package, status FROM check_status_history ORDER BY package")
  expect_equal(setNames(history$status, history$package), want)
  deadlines <- .db_query(dir, "SELECT package, worst_status FROM cran_check_deadlines ORDER BY package")
  expect_equal(setNames(deadlines$worst_status, deadlines$package), want)
})

test_that("the table removal_reasons of earlier releases is gone after a run", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture())$status, 0L)
  file.rename(file.path(dir, "manifest.json"), file.path(dir, "prior-manifest.json"))
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "metadata.db"))
  DBI::dbExecute(con, "CREATE TABLE IF NOT EXISTS removal_reasons (package TEXT PRIMARY KEY, reason TEXT)")
  DBI::dbDisconnect(con)

  r <- .run_update(dir, .cran_fixture())
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_false("removal_reasons" %in% names(m$tables))
  expect_false(any(grepl("removal_reasons", readLines(file.path(dir, "release_notes.md")))))
})

test_that("the table package_news of earlier releases is gone after a run", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir, .cran_fixture())$status, 0L)
  file.rename(file.path(dir, "manifest.json"), file.path(dir, "prior-manifest.json"))
  writeLines("v20261001-060000", file.path(dir, "prior-tag.txt"))
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "metadata.db"))
  DBI::dbExecute(con, "DROP TABLE IF EXISTS package_news")
  DBI::dbExecute(con, "CREATE TABLE package_news (id INTEGER PRIMARY KEY, package TEXT, version TEXT, news_text TEXT)")
  DBI::dbExecute(con, "INSERT INTO package_news VALUES (1, 'pkgA', '1.0', '# pkgA 1.0')")
  DBI::dbDisconnect(con)
  r <- .run_update(dir, .cran_fixture())
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_false("package_news" %in% names(m$tables))
  expect_false(any(grepl("package_news|NEWS", c(r$out, readLines(file.path(dir, "release_notes.md"))))))
})

test_that("the manifest says complete only when every table read from CRAN has rows", {
  complete <- function(fx) {
    dir <- withr::local_tempdir()
    r <- .run_update(dir, fx)
    expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
    jsonlite::fromJSON(file.path(dir, "manifest.json"))$complete
  }
  expect_true(complete(.cran_fixture()))
  for (part in c("check_details", "check_issues", "authors", "package_db")) {
    fx <- .cran_fixture()
    fx[part] <- list(NULL)
    expect_false(complete(fx), info = part)
  }
})
