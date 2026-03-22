# =============================================================================
# Download_CSN.R
# Downloads all CSN (Chemical Speciation Network) data from the EPA AQS API
#
# EPA AQS API docs: https://aqs.epa.gov/aqsweb/documents/data_api.html
# Register for a key: https://aqs.epa.gov/data/api/signup?email=YOUR_EMAIL
# =============================================================================

# Install any missing packages automatically
required_packages <- c("httr", "jsonlite", "dplyr", "readr", "purrr")
missing_packages  <- required_packages[!required_packages %in% installed.packages()[, "Package"]]
if (length(missing_packages) > 0) {
  message("Installing missing packages: ", paste(missing_packages, collapse = ", "))
  install.packages(missing_packages)
}

library(httr)
library(jsonlite)
library(dplyr)
library(readr)
library(purrr)

# =============================================================================
# 1. USER SETTINGS -- edit these before running
# =============================================================================

email      <- "stewardandflourish@gmail.com"   # AQS-registered email
key        <- "greygazelle97"             # Key emailed to you after sign-up

start_year <- 2000                       # First year to download
as.integer(format(Sys.Date(), "%Y")) - 1  # Last complete year

output_dir <- "data/CSN_raw"            # Where to save downloaded CSVs

# =============================================================================
# 2. SETUP
# =============================================================================

base_url <- "https://aqs.epa.gov/data/api"

dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

# =============================================================================
# 3. API HELPER FUNCTIONS
# =============================================================================

#' Make a single GET request to the AQS API
#' Returns a tibble of the Data field, or NULL on failure
aqs_get <- function(endpoint, params, retries = 3, pause = 1) {

  url    <- paste0(base_url, endpoint)
  params <- c(list(email = email, key = key), params)

  for (attempt in seq_len(retries)) {

    resp <- tryCatch(
      GET(url, query = params, timeout(120)),
      error = function(e) {
        message("    [Connection error] ", conditionMessage(e))
        NULL
      }
    )

    if (is.null(resp)) {
      Sys.sleep(10 * attempt)
      next
    }

    if (status_code(resp) == 200) {
      parsed <- tryCatch(
        fromJSON(content(resp, "text", encoding = "UTF-8"), flatten = TRUE),
        error = function(e) {
          message("    [JSON parse error] ", conditionMessage(e))
          NULL
        }
      )
      if (!is.null(parsed) && !is.null(parsed$Data)) {
        Sys.sleep(pause)
        return(as_tibble(parsed$Data))
      }
      # API returned 200 but no Data (e.g. no records for that state/year)
      Sys.sleep(pause)
      return(tibble())
    }

    # Non-200 status
    message("    [HTTP ", status_code(resp), "] attempt ", attempt, "/", retries)
    Sys.sleep(10 * attempt)
  }

  warning("Failed after ", retries, " attempts: ", url)
  NULL
}

# =============================================================================
# 4. STEP 1 -- Discover CSN parameter codes
# =============================================================================

message("\n=== Step 1: Fetching parameter class list ===")

all_classes <- aqs_get("/list/classes", list())

if (is.null(all_classes) || nrow(all_classes) == 0) {
  stop("Could not fetch class list. Check your email/key credentials.")
}

# Print all classes so you can see what's available
message("Available classes:\n", paste(all_classes$code, collapse = ", "))

# Filter to CSN-related classes (adjust the pattern if needed)
csn_class_codes <- all_classes$code[all_classes$code %in% c("MET",
                                                            "PM10 SPECIATION",
                                                            "SPECIATION",
                                                            "SPECIATION CARBON",
                                                            "SPECIATION CATION/ANION",
                                                            "SPECIATION METALS")]

if (length(csn_class_codes) == 0) {
  message("No class matched 'CSN/SPEC'. Falling back to 'CSN'.")
  csn_class_codes <- "CSN"
}

message("Using class(es): ", paste(csn_class_codes, collapse = ", "))

# Retrieve parameter codes for each class
message("\n=== Step 2: Fetching CSN parameter codes ===")

param_list <- map_dfr(csn_class_codes, function(pc) {
  message("  Fetching params for class: ", pc)
  aqs_get("/list/parametersByClass", list(pc = pc))
})

if (is.null(param_list) || nrow(param_list) == 0) {
  stop("Could not retrieve any CSN parameter codes.")
}

param_codes <- unique(param_list$code)
message("Found ", length(param_codes), " unique CSN parameter codes.")

# The AQS API accepts up to 5 comma-separated param codes per request
BATCH_SIZE   <- 5
param_batches <- split(param_codes,
                       ceiling(seq_along(param_codes) / BATCH_SIZE))
param_batches <- lapply(param_batches, paste, collapse = ",")
message("Split into ", length(param_batches), " parameter batches of up to ",
        BATCH_SIZE, ".")

# =============================================================================
# 5. STEP 2 -- Get all US state FIPS codes
# =============================================================================

message("\n=== Step 3: Fetching state list ===")

states_df   <- aqs_get("/list/states", list())
state_codes <- c("55") #state_codes <- states_df$code          # 2-digit zero-padded FIPS (e.g. "01")
message("Found ", length(state_codes), " states/territories.")

# =============================================================================
# 6. STEP 3 -- Download daily data, looping over years x states x param batches
# =============================================================================

message("\n=== Step 4: Downloading CSN daily data ===")
message("Year range : ", start_year, " - ", end_year)
message("Output dir : ", output_dir, "\n")

for (yr in start_year:end_year) {

  yr_dir <- file.path(output_dir, yr)
  dir.create(yr_dir, showWarnings = FALSE)

  bdate <- paste0(yr, "0101")
  edate <- paste0(yr, "1231")

  for (st in state_codes) {

    out_file <- file.path(yr_dir, paste0("CSN_state", st, "_", yr, ".csv"))

    if (file.exists(out_file)) {
      message("  [SKIP] ", basename(out_file), " already exists")
      next
    }

    message("  Downloading: state=", st, "  year=", yr, " ...")

    # Loop through parameter batches and collect results
    batch_results <- map(param_batches, function(pb) {
      aqs_get(
        "/dailyData/byState",
        list(param  = pb,
             bdate  = bdate,
             edate  = edate,
             state  = st),
        pause = 0.5        # small delay between batch calls
      )
    })

    df <- bind_rows(Filter(Negate(is.null), batch_results))

    if (nrow(df) > 0) {
      write_csv(df, out_file)
      message("    -> Saved ", nrow(df), " rows to ", basename(out_file))
    } else {
      message("    -> No data returned for state=", st, " year=", yr)
    }
  }
}

