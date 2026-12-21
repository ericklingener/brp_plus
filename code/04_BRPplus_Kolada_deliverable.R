# Install and load required libraries
if (!require("pacman")) install.packages("pacman")
pacman::p_load(here, readr, dplyr, ggplot2, conflicted)
conflicts_prefer(
  dplyr::filter(),
  dplyr::lag(),
  dplyr::left_join()
)

# Import ####
# Importera BRPdata-data för stämpelår t (aka t-0) 
csv_path <- here::here("104_BRPplus_Kolada_deliverable")

# Importera data
t_0 <- readr::read_csv2(
  file = paste0(csv_path, "/brpplus_stand_maxmin_final.csv"),
  locale = locale(encoding = "UTF-8"),  
  col_types = cols(municipality_id = col_character()),
  show_col_types = FALSE
)

start_kommun_kodnyckel_tbl <- readr::read_csv2(
  file = paste0(csv_path, "/start_kommun_kodnyckel_tbl.csv"),
  locale = locale(encoding = "UTF-8"),  
  col_types = cols(municipality_id = col_character()),
  show_col_types = FALSE
)

start_region_kodnyckel_tbl <- readr::read_csv2(
  file = paste0(csv_path, "/start_region_kodnyckel_tbl.csv"),
  locale = locale(encoding = "UTF-8"),  
  col_types = cols(municipality_id = col_character()),
  show_col_types = FALSE
)

start_riket_kodnyckel_tbl <- readr::read_csv2(
  file = paste0(csv_path, "/start_riket_kodnyckel_tbl.csv"),
  locale = locale(encoding = "UTF-8"),  
  col_types = cols(municipality_id = col_character()),
  show_col_types = FALSE
)

# ####


# Intro ####
# Kolada ska ha fyra filer levererat i fyra separata XLSX-filer: 
#    1.kolada_totalindex_kommunYYYY
#    2.kolada_temaindex_kommunYYYY
#    3.kolada_totalindex_regionYYYY
#    4.kolada_temaindex_regionYYYY

# Justera stämpelåret manuellt, det används bara i exporten
stämpelår <- 2025 

# ####

# 1.kolada_totalindex_kommunYYYY ####
# 1.a. Välj ut kolumner
kolada_totalindex_kommun_raw <- t_0 %>%
  filter(municipality_type == "K" | municipality_type == "R") %>%
  distinct(municipality_id, municipality, Del, gender, mean_kommun_del_final) %>%
  arrange(municipality_id)

# 1.b. Joina med geografiska namn
kolada_totalindex_kommun_joined <- kolada_totalindex_kommun_raw %>%
  left_join(
    start_kommun_kodnyckel_tbl %>%
      mutate(Kommun_kod = as.character(Kommun_kod)) %>%   # double -> character
      select(Kommun_kod, Kommun_kod_S, Kommun_namn),
    by = c("municipality_id" = "Kommun_kod")
  ) %>%
  mutate(
    Kommun_kod_S_namn = paste0(Kommun_kod_S, " ", Kommun_namn)
  )

# 1.c. Städa upp datat och skapa slutgiltlig tabell
kolada_totalindex_kommun <- kolada_totalindex_kommun_joined %>%
  
  # Byt namn på gender -> Kon och recoda värdena
  rename(Kon = gender) %>%
  mutate(
    Kon = recode(
      Kon,
      "K" = "Kvinnor",
      "M" = "Män",
      "T" = "Totalt",
      .default = Kon
    )
  ) %>%
  
  # Byt namn Kommun_kod_S_namn -> Region
  rename(Region = Kommun_kod_S_namn) %>%
  
  # Byt namn mean_kommun_del_final -> Varde_stand
  rename(Varde_stand = mean_kommun_del_final) %>%
  
  # Lägg till Riket-variabler
  mutate(
    Region = if_else(is.na(Kommun_kod_S), "00 Riket", Region)) %>%
  
  # Ta bort kolumner
  select(-municipality_id, -municipality, -Kommun_kod_S, -Kommun_namn) %>%
  
  # Ange ordning för kolumner 
  select(Region, Del, Kon, Varde_stand, everything()) %>%
  
  # Sortera datat
  arrange(Region, Del, Kon)

# ####

# 2.kolada_temaindex_kommunYYYY ####
# 2.a. Välj ut kolumner
kolada_temaindex_kommun_raw <- t_0 %>%
  filter(municipality_type == "K" | municipality_type == "R") %>%
  distinct(municipality_id, municipality, Del, Tema, gender, mean_kommun_tema_final) %>%
  arrange(municipality_id)

# 2.b. Joina med geografiska namn
kolada_temaindex_kommun_joined <- kolada_temaindex_kommun_raw %>%
  left_join(
    start_kommun_kodnyckel_tbl %>%
      mutate(Kommun_kod = as.character(Kommun_kod)) %>%   # double -> character
      select(Kommun_kod, Kommun_kod_S, Kommun_namn),
    by = c("municipality_id" = "Kommun_kod")
  ) %>%
  mutate(
    Kommun_kod_S_namn = paste0(Kommun_kod_S, " ", Kommun_namn)
  )

# 2.c. Städa upp datat och skapa slutgiltlig tabell
kolada_temaindex_kommun <- kolada_temaindex_kommun_joined %>%
  
  # Byt namn på gender -> Kon och recoda värdena
  rename(Kon = gender) %>%
  mutate(
    Kon = recode(
      Kon,
      "K" = "Kvinnor",
      "M" = "Män",
      "T" = "Totalt",
      .default = Kon
    )
  ) %>%
  
  # Byt namn Kommun_kod_S_namn -> Region
  rename(Region = Kommun_kod_S_namn) %>%
  
  # Byt namn mean_kommun_del_final -> Varde_stand
  rename(Varde_stand = mean_kommun_tema_final) %>%
  
  # Lägg till Riket-variabler
  mutate(
    Region = if_else(is.na(Kommun_kod_S), "00 Riket", Region)) %>%
  
  # Ta bort kolumner
  select(-municipality_id, -municipality, -Kommun_kod_S, -Kommun_namn) %>%
  
  # Ange ordning för kolumner 
  select(Region, Del, Kon, Tema, Varde_stand, everything()) %>%
  
  # Sortera datat
  arrange(Region, Del, Kon, Tema) %>%
  
  # Fixa Teman
  mutate(Tema = sub(" - .*", "", Tema))

# ####

# 3.kolada_totalindex_regionYYYY ####
# 3.a. Välj ut regioner
kolada_totalindex_region_raw <- t_0 %>%
  filter(municipality_type == "L" | municipality_type == "R") %>%
  distinct(municipality_id, municipality, Del, gender, mean_region_del_final) %>%
  arrange(municipality_id)

# 3.b. Joina med geografiska namn
kolada_totalindex_region_joined <- kolada_totalindex_region_raw %>%
  left_join(
    start_region_kodnyckel_tbl %>%
      mutate(Lan_kod = as.character(Lan_kod)) %>%   # double -> character
      select(Lan_kod, Lan_kod_S, Lan_Namn),
    by = c("municipality_id" = "Lan_kod")
  ) %>%
  mutate(
    Lan_kod_S_namn = paste0(Lan_kod_S, " ", Lan_Namn)
  )

# 3.c. Städa upp datat och skapa slutgiltlig tabell
kolada_totalindex_region <- kolada_totalindex_region_joined %>%
  
  # Byt namn på gender -> Kon och recoda värdena
  rename(Kon = gender) %>%
  mutate(
    Kon = recode(
      Kon,
      "K" = "Kvinnor",
      "M" = "Män",
      "T" = "Totalt",
      .default = Kon
    )
  ) %>%
  
  # Byt namn Lan_kod_S_namn -> Region
  rename(Region = Lan_kod_S_namn) %>%
  
  # Byt namn mean_kommun_del_final -> Varde_stand
  rename(Varde_stand = mean_region_del_final) %>%
  
  # Lägg till Riket-variabler
  mutate(
    Region = if_else(is.na(Lan_kod_S), "00 Riket", Region)) %>%
  
  # Ta bort kolumner
  select(-municipality_id, -municipality, -Lan_kod_S, -Lan_Namn) %>%
  
  # Ange ordning för kolumner 
  select(Region, Del, Kon, Varde_stand, everything()) %>%
  
  # Sortera datat
  arrange(Region, Del, Kon)

# ####

# 4.kolada_temaindex_regionYYYY ####
# 4.a. Välj ut regioner
kolada_temaindex_region_raw <- t_0 %>%
  filter(municipality_type == "L" | municipality_type == "R") %>%
  distinct(municipality_id, municipality, Del, Tema, gender, mean_region_tema_final) %>%
  arrange(municipality_id)

# 4.b. Joina med geografiska namn
kolada_temaindex_region_joined <- kolada_temaindex_region_raw %>%
  left_join(
    start_region_kodnyckel_tbl %>%
      mutate(Lan_kod = as.character(Lan_kod)) %>%   # double -> character
      select(Lan_kod, Lan_kod_S, Lan_Namn),
    by = c("municipality_id" = "Lan_kod")
  ) %>%
  mutate(
    Lan_kod_S_namn = paste0(Lan_kod_S, " ", Lan_Namn)
  )

# 4.c. Städa upp datat och skapa slutgiltlig tabell
kolada_temaindex_region <- kolada_temaindex_region_joined %>%
  
  # Byt namn på gender -> Kon och recoda värdena
  rename(Kon = gender) %>%
  mutate(
    Kon = recode(
      Kon,
      "K" = "Kvinnor",
      "M" = "Män",
      "T" = "Totalt",
      .default = Kon
    )
  ) %>%
  
  # Byt namn Lan_kod_S_namn -> Region
  rename(Region = Lan_kod_S_namn) %>%
  
  # Byt namn mean_kommun_del_final -> Varde_stand
  rename(Varde_stand = mean_region_tema_final) %>%
  
  # Lägg till Riket-variabler
  mutate(
    Region = if_else(is.na(Lan_kod_S), "00 Riket", Region)) %>%
  
  # Ta bort kolumner
  select(-municipality_id, -municipality, -Lan_kod_S, -Lan_Namn) %>%
  
  # Ange ordning för kolumner 
  select(Region, Del, Kon, Tema, Varde_stand, everything()) %>%
  
  # Sortera datat
  arrange(Region, Del, Kon, Tema) %>%
  
  # Fixa Teman
  mutate(Tema = sub(" - .*", "", Tema))


# ####

# Export ####
#    1.kolada_totalindex_kommunYYYY
readr::write_csv2(
  kolada_totalindex_kommun,
  file.path(
    csv_path,
    paste0("1.kolada_totalindex_kommun", stämpelår, ".csv")
  )
)

#    2.kolada_temaindex_kommunYYYY
readr::write_csv2(
  kolada_temaindex_kommun,
  file.path(
    csv_path,
    paste0("2.kolada_temaindex_kommun", stämpelår, ".csv")
  )
)

#    3.kolada_totalindex_regionYYYY
readr::write_csv2(
  kolada_totalindex_region,
  file.path(
    csv_path,
    paste0("3.kolada_totalindex_region", stämpelår, ".csv")
  )
)

#    4.kolada_temaindex_regionYYYY
readr::write_csv2(
  kolada_temaindex_region,
  file.path(
    csv_path,
    paste0("4.kolada_temaindex_region", stämpelår, ".csv")
  )
)
# ####