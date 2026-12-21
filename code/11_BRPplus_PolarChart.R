# Install and load required libraries
library(pacman)
pacman::p_load(ggplot2, scales, stringr, here, readr, dplyr, forcats)

csv_path <- here("start_BRP_plus_indikatorer_tbl.csv")

ind_tbl <- readr::read_csv2(
  file = csv_path,
  locale = readr::locale(encoding = "UTF-8"),  
  show_col_types = FALSE
)

# 1) Filtrera på Del == "Livskvalitet" och lista unika Tema
# 2) I samma dataframe: räkna unika Indikator_ID per Tema
tema_summary <- ind_tbl %>%
  mutate(
    Del  = trimws(Del),   # städa ev. släpande mellanslag
    Tema = trimws(Tema)   # städa ev. släpande mellanslag
  ) %>%
  filter(Del == "Livskvalitet") %>%
  group_by(Tema, Sortering) %>%
  summarise(
    antal_unika_Indikator_ID = n_distinct(Indikator_ID, na.rm = TRUE),
    .groups = "drop"
  ) %>%
  arrange(Sortering)

# Titta på resultatet
print(tema_summary)

# Förbred datat inför polar plot
data <- tema_summary %>%
  mutate(
    Tema = str_squish(str_replace_all(Tema, "\u00A0", " ")),     # Städa ev. icke-brytande mellanslag
    Tema_short = str_trim(str_split_fixed(Tema, " - ", 2)[, 1]),
    Tema_short_2 = str_replace(Tema, "^T\\d+\\s*-\\s*", ""),
    Antal_av_Number = antal_unika_Indikator_ID
  ) %>%
  arrange(Sortering) %>%
  mutate(
    Tema_Livskvalitet = factor(Tema, levels = unique(Tema)) # Sätt faktorordningen efter Sortering (så cirkeln blir i rätt ordning)
  )



# Polar plot
ggplot(data, aes(x = Tema_Livskvalitet, y = Antal_av_Number, fill = Tema_Livskvalitet)) +
  geom_bar(stat = "identity") +
  scale_y_continuous(breaks = 0:max(data$Antal_av_Number), limits = c(0, max(data$Antal_av_Number)), expand = c(0, 0)) +  # En polar-plot-ring per indikator
  coord_polar() +
  theme_minimal() +
  theme(axis.text.x = element_text(angle = 0, hjust = 1, vjust = 0.5, size = 9), 
        axis.text.y = element_blank(),  
        axis.ticks.y = element_blank(),
        plot.margin = grid::unit(rep(0.1, 4), "cm")) + 
  scale_x_discrete(labels = data$Tema_short) +  
  theme(axis.text.x = element_text(hjust = 1, vjust = 1)) + 
  labs(
    title = paste0("Uppbyggnad av BRP+ Livskvalitet ", 2025),   # ändra året manuellt
    y = paste0("Totalt antal indikatorer (n=", sum(data$Antal_av_Number), ")"),
    x = ""
  )
