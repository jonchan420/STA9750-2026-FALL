# =============================================================================
# R/demand_data.R
# Reusable data pipeline for "Demand: Do Protected Bike Lanes Follow Riders
# Instead of Risk?" (STA 9750 final project, Citi That Never Sleeps).
#
# Three public functions:
#   demand_settings()      default settings (years, hours, cache folder, ...)
#   download_demand_data() downloads + caches every raw dataset
#   build_nta_table()      turns the raw data into one row per neighborhood
#
# Nothing here is specific to this report: change the settings (e.g. another
# crash window or ACS year) and the same functions rebuild the table.
# Download helpers are adapted, with credit, from our team's shared pipeline
# (01_pull_data.R / 02_analysis.R, Citi That Never Sleeps).
# =============================================================================

demand_settings <- function(...) {
  s <- list(
    crash_years  = 2019:2024,
    acs_year     = 2023,                  # ACS 5-year release (2019-2023)
    lodes_year   = 2022,
    day_hours    = c(6, 19),              # 6:00 up to 18:59
    weekdays     = TRUE,                  # Monday-Friday only
    lane_asof    = as.Date("2021-12-31"), # lane network frozen mid-window
    min_daytime  = 5000,                  # drop tiny neighborhoods
    data_dir     = file.path("data", "final_project"),
    refresh      = FALSE,                 # TRUE re-downloads everything
    portal       = "https://data.cityofnewyork.us",
    counties     = c("005", "047", "061", "081", "085"),
    crs          = 2263                   # NY State Plane (feet)
  )
  modifyList(s, list(...))
}

# ---- Low-level helpers -------------------------------------------------------

# Load an object from the cache, or run `download_fn` and cache the result.
cached <- function(name, download_fn, cfg) {
  dir.create(cfg$data_dir, recursive = TRUE, showWarnings = FALSE)
  path <- file.path(cfg$data_dir, paste0(name, ".rds"))
  if (file.exists(path) && !cfg$refresh) return(readRDS(path))
  obj <- download_fn()
  saveRDS(obj, path)
  obj
}

# Fail loudly if an NYC Open Data dataset was renamed or lost a column, instead
# of silently downloading the wrong thing.
check_portal <- function(id, expected_name, needed_cols, cfg) {
  meta <- jsonlite::fromJSON(sprintf("%s/api/views/%s.json", cfg$portal, id))
  if (!identical(meta$name, expected_name))
    stop(sprintf("Dataset %s is now named '%s', expected '%s'.", id, meta$name, expected_name))
  absent <- setdiff(needed_cols, meta$columns$fieldName)
  if (length(absent)) stop("Dataset ", id, " is missing: ", paste(absent, collapse = ", "))
  invisible(TRUE)
}

# Page through the Socrata API 50,000 rows at a time. $where/$select run on
# the server, so only the rows and columns we need are transferred. Retries
# with backoff because the portal occasionally times out.
portal_get <- function(id, cfg, select = NULL, where = NULL, order = ":id",
                       fmt = c("csv", "geojson")) {
  fmt <- match.arg(fmt)
  page_size <- 50000; offset <- 0; pages <- list()
  repeat {
    q <- c(`$select` = select, `$where` = where, `$order` = order,
           `$limit` = page_size, `$offset` = offset)
    url <- sprintf("%s/resource/%s.%s?%s", cfg$portal, id, fmt,
                   paste(names(q), vapply(q, URLencode, "", reserved = TRUE),
                         sep = "=", collapse = "&"))
    tmp <- tempfile(fileext = paste0(".", fmt))
    for (attempt in 1:4) {
      ok <- tryCatch(download.file(url, tmp, quiet = TRUE, mode = "wb"),
                     error = function(e) 1, warning = function(w) 1)
      if (ok == 0) break
      if (attempt == 4) stop("NYC Open Data request kept failing: ", url)
      Sys.sleep(10 * attempt)
    }
    page <- if (fmt == "csv") readr::read_csv(tmp, col_types = readr::cols(.default = "c"), progress = FALSE)
            else sf::st_read(tmp, quiet = TRUE)
    pages[[length(pages) + 1]] <- page
    if (nrow(page) < page_size) break
    offset <- offset + page_size
  }
  dplyr::bind_rows(pages)
}

# Download one Census ACS table-based summary file (whole US, pipe-delimited)
# and keep only NYC tracts. No API key needed.
acs_table <- function(tab, cells, cfg) {
  url <- sprintf(paste0("https://www2.census.gov/programs-surveys/acs/summary_file/%d/",
                        "table-based-SF/data/5YRData/acsdt5y%d-%s.dat"),
                 cfg$acs_year, cfg$acs_year, tab)
  tmp <- tempfile(fileext = ".dat")
  download.file(url, tmp, quiet = TRUE, mode = "wb")
  d <- readr::read_delim(tmp, delim = "|", col_types = readr::cols(.default = "c"), progress = FALSE)
  absent <- setdiff(cells, names(d))
  if (length(absent)) stop("ACS table ", tab, " lacks: ", paste(absent, collapse = ", "))
  keep <- paste0("1400000US36", cfg$counties)
  d |>
    dplyr::filter(substr(GEO_ID, 1, 14) %in% keep) |>
    dplyr::transmute(geoid = sub("^1400000US", "", GEO_ID),
                     dplyr::across(dplyr::all_of(cells), as.numeric))
}

# ---- Download everything -----------------------------------------------------

download_demand_data <- function(cfg = demand_settings()) {
  list(
    nta = cached("nta_boundaries", function() {
      check_portal("9nt8-h7nd", "2020 Neighborhood Tabulation Areas (NTAs)",
                   c("nta2020", "ntaname", "ntatype", "boroname"), cfg)
      portal_get("9nt8-h7nd", cfg, fmt = "geojson")
    }, cfg),

    tract_nta = cached("tract_nta_equiv", function() {
      check_portal("hm78-6dwm", "2020 Census Tracts to 2020 NTAs and CDTAs Equivalency",
                   c("geoid", "ntacode"), cfg)
      portal_get("hm78-6dwm", cfg, select = "geoid, ntacode")
    }, cfg),

    # Only crashes with a cyclist hurt or killed, one year per request series.
    crashes = cached("crashes_cyclist", function() {
      check_portal("h9gi-nx95", "Motor Vehicle Collisions - Crashes",
                   c("crash_date", "crash_time", "latitude", "longitude",
                     "number_of_cyclist_injured", "number_of_cyclist_killed"), cfg)
      dplyr::bind_rows(lapply(cfg$crash_years, function(yr) {
        portal_get("h9gi-nx95", cfg, order = "collision_id",
          select = paste("collision_id, crash_date, crash_time, latitude, longitude,",
                         "number_of_cyclist_injured, number_of_cyclist_killed"),
          where  = sprintf(paste("crash_date between '%d-01-01T00:00:00' and '%d-12-31T23:59:59'",
                                 "and (number_of_cyclist_injured > 0 or number_of_cyclist_killed > 0)"),
                           yr, yr))
      }))
    }, cfg),

    bike = cached("bike_routes", function() {
      check_portal("mzxg-pwib", "New York City Bike Routes",
                   c("ft_facilit", "tf_facilit", "ft2facilit", "tf2facilit", "instdate", "ret_date"), cfg)
      portal_get("mzxg-pwib", cfg, fmt = "geojson", select = paste(
        "the_geom, segmentid, status, facilitycl, ft_facilit, tf_facilit,",
        "ft2facilit, tf2facilit, onoffst, instdate, ret_date"))
    }, cfg),

    streets = cached("street_centerline", function() {
      check_portal("inkn-q76z", "Centerline", c("the_geom", "rw_type"), cfg)
      portal_get("inkn-q76z", cfg, fmt = "geojson", select = "the_geom, physicalid, rw_type",
                 where = "rw_type = '1'")   # ordinary streets only
    }, cfg),

    # ACS estimates (_E) plus margins of error (_M) for the bike commute cells,
    # so the reliability of each neighborhood's bike share can be checked.
    acs = cached("acs_tracts_moe", function() {
      cells <- list(b01003 = "B01003_E001",
                    b08301 = c("B08301_E001", "B08301_M001", "B08301_E018", "B08301_M018"),
                    b03002 = c("B03002_E001", "B03002_E004", "B03002_E012"),
                    c17002 = c("C17002_E001", "C17002_E002", "C17002_E003"),
                    b23025 = "B23025_E004")
      tabs <- lapply(names(cells), \(t) acs_table(t, cells[[t]], cfg))
      Reduce(\(a, b) dplyr::full_join(a, b, by = "geoid"), tabs)
    }, cfg),

    lodes = cached("lodes_tracts", function() {
      url <- sprintf("https://lehd.ces.census.gov/data/lodes/LODES8/ny/wac/ny_wac_S000_JT00_%d.csv.gz",
                     cfg$lodes_year)
      tmp <- tempfile(fileext = ".csv.gz"); download.file(url, tmp, quiet = TRUE, mode = "wb")
      readr::read_csv(tmp, col_types = readr::cols(w_geocode = "c", C000 = "d", .default = "-"),
                      progress = FALSE) |>
        dplyr::mutate(geoid = substr(w_geocode, 1, 11)) |>
        dplyr::filter(substr(geoid, 3, 5) %in% cfg$counties) |>
        dplyr::group_by(geoid) |>
        dplyr::summarise(jobs = sum(C000), .groups = "drop")
    }, cfg)
  )
}

# ---- Build one row per neighborhood ------------------------------------------

# Kilometers of `lines` falling inside each NTA (lines cut at NTA borders).
km_by_nta <- function(lines, nta, name) {
  pieces <- sf::st_intersection(sf::st_sf(geometry = sf::st_geometry(lines)), nta["nta2020"])
  pieces |>
    sf::st_drop_geometry() |>
    dplyr::mutate(km = as.numeric(sf::st_length(pieces)) * 0.0003048) |>
    dplyr::group_by(nta2020) |>
    dplyr::summarise("{name}" := sum(km), .groups = "drop")
}

build_nta_table <- function(raw, cfg = demand_settings()) {
  nta <- raw$nta |> sf::st_transform(cfg$crs) |>
    dplyr::select(nta2020, ntaname, ntatype, borough = boroname)

  # Census: sum tract COUNTS first, then compute percentages, so large tracts
  # weigh more. Margins of error for sums combine as sqrt(sum(MOE^2)) (Census
  # Bureau approximation for aggregated estimates).
  census <- raw$tract_nta |>
    dplyr::left_join(raw$acs, by = "geoid") |>
    dplyr::left_join(raw$lodes, by = "geoid") |>
    dplyr::mutate(jobs = dplyr::coalesce(jobs, 0)) |>
    dplyr::group_by(nta2020 = ntacode) |>
    dplyr::summarise(
      dplyr::across(c(dplyr::matches("_E0"), jobs), \(x) sum(x, na.rm = TRUE)),
      moe_workers = sqrt(sum(B08301_M001^2, na.rm = TRUE)),
      moe_bikers  = sqrt(sum(B08301_M018^2, na.rm = TRUE)),
      .groups = "drop") |>
    dplyr::transmute(
      nta2020,
      residents        = B01003_E001,
      workers          = B08301_E001,
      bike_commuters   = B08301_E018,
      bike_commute_pct = 100 * B08301_E018 / B08301_E001,
      # MOE of a proportion (Census formula); falls back to the ratio formula
      # when the term under the square root is negative.
      bike_moe_pct = 100 * {
        p <- B08301_E018 / B08301_E001
        u <- moe_bikers^2 - p^2 * moe_workers^2
        sqrt(ifelse(u >= 0, u, moe_bikers^2 + p^2 * moe_workers^2)) / B08301_E001
      },
      pct_black        = 100 * B03002_E004 / B03002_E001,
      pct_hispanic     = 100 * B03002_E012 / B03002_E001,
      poverty          = 100 * (C17002_E002 + C17002_E003) / C17002_E001,
      daytime_pop      = B01003_E001 - B23025_E004 + jobs)

  # Crashes: weekday daytime, placed in neighborhoods by location.
  crashes <- raw$crashes |>
    dplyr::mutate(date = as.Date(substr(crash_date, 1, 10)),
                  hour = as.integer(sub(":.*", "", crash_time)),
                  lat  = as.numeric(latitude), lon = as.numeric(longitude),
                  cyclist_cas = as.numeric(number_of_cyclist_injured) +
                                as.numeric(number_of_cyclist_killed)) |>
    dplyr::filter(cyclist_cas > 0,
                  as.integer(format(date, "%Y")) %in% cfg$crash_years,
                  !cfg$weekdays | as.integer(format(date, "%u")) <= 5,
                  hour >= cfg$day_hours[1], hour < cfg$day_hours[2])
  no_coords <- is.na(crashes$lat) | crashes$lat == 0

  crash_counts <- crashes[!no_coords, ] |>
    sf::st_as_sf(coords = c("lon", "lat"), crs = 4326) |>
    sf::st_transform(cfg$crs) |>
    sf::st_join(nta["nta2020"], join = sf::st_within) |>
    sf::st_drop_geometry() |>
    dplyr::filter(!is.na(nta2020)) |>
    dplyr::group_by(nta2020) |>
    dplyr::summarise(casualties = sum(cyclist_cas), .groups = "drop")

  # Protected lanes in place on lane_asof (any direction marked "Protected").
  bike <- raw$bike |> sf::st_transform(cfg$crs) |>
    dplyr::mutate(instdate = as.Date(substr(instdate, 1, 10)),
                  ret_date = as.Date(substr(ret_date, 1, 10)))
  b <- sf::st_drop_geometry(bike)
  is_protected <- with(b,
    dplyr::coalesce(ft_facilit == "Protected", FALSE) | dplyr::coalesce(tf_facilit == "Protected", FALSE) |
    dplyr::coalesce(ft2facilit == "Protected", FALSE) | dplyr::coalesce(tf2facilit == "Protected", FALSE))
  in_place <- with(b, !is.na(instdate) & instdate <= cfg$lane_asof &
                      (is.na(ret_date) | ret_date > cfg$lane_asof))

  lane_km   <- km_by_nta(bike[is_protected & in_place, ], nta, "protected_km")
  street_km <- km_by_nta(sf::st_transform(raw$streets, cfg$crs), nta, "street_km")

  nta_all <- nta |>
    dplyr::left_join(census, by = "nta2020") |>
    dplyr::left_join(crash_counts, by = "nta2020") |>
    dplyr::left_join(lane_km, by = "nta2020") |>
    dplyr::left_join(street_km, by = "nta2020") |>
    dplyr::mutate(dplyr::across(c(casualties, protected_km), \(x) dplyr::coalesce(x, 0)),
                  coverage_pct = pmin(100 * protected_km / street_km, 100),
                  analyzed = ntatype == "0" & !is.na(daytime_pop) & daytime_pop >= cfg$min_daytime)

  zs <- function(x) as.numeric(scale(x))
  d_sf <- nta_all |>
    dplyr::filter(analyzed) |>
    dplyr::mutate(borough    = factor(borough),
                  need       = 1000 * casualties / daytime_pop,  # per 1,000 daytime pop
                  coverage   = coverage_pct / 100,               # share, for the models
                  bike_cv    = (bike_moe_pct / 1.645) / bike_commute_pct,  # coefficient of variation
                  z_bike     = zs(bike_commute_pct), z_need = zs(need),
                  z_black    = zs(pct_black), z_hispanic = zs(pct_hispanic), z_poverty = zs(poverty))

  stopifnot(!anyNA(sf::st_drop_geometry(d_sf)[c("bike_commute_pct", "coverage_pct", "need")]))
  list(nta_all = nta_all, d_sf = d_sf, d = sf::st_drop_geometry(d_sf),
       crashes = crashes, no_coords = no_coords)
}
