library(tidyverse)

df <- tribble(
  ~Länskod, ~Länsnamn, ~Landsbygdskommuner, ~Blandade_kommuner, ~Storstadskommuner, ~Län,
  1,  "Stockholm",         54.59, 62.81, 55.71, 56.95,
  3,  "Uppsala",           50.13, 54.64, NA,    52.39,
  4,  "Södermanland",      48.75, 49.63, NA,    49.34,
  5,  "Östergötland",      54.00, 54.84, NA,    54.39,
  6,  "Jönköping",         55.80, 58.57, NA,    57.29,
  7,  "Kronoberg",         46.47, 52.44, NA,    48.71,
  8,  "Kalmar",            53.52, 55.25, NA,    54.24,
  9,  "Gotland",           59.41, NA,    NA,    59.41,
  10, "Blekinge",          51.17, 53.79, NA,    52.74,
  12, "Skåne",             50.65, 52.74, 56.93, 52.42,
  13, "Halland",           58.81, 57.17, NA,    58.26,
  14, "Västra Götaland",   54.53, 57.15, 60.48, 56.02,
  17, "Värmland",          49.41, 53.18, NA,    51.29,
  18, "Örebro",            49.60, 52.86, NA,    50.96,
  19, "Västmanland",       47.61, 51.16, NA,    50.45,
  20, "Dalarna",           54.55, 55.08, NA,    54.69,
  21, "Gävleborg",         52.37, 51.37, NA,    52.07,
  22, "Västernorrland",    53.98, 55.06, NA,    54.44,
  23, "Jämtland",          55.08, 59.03, NA,    55.57,
  24, "Västerbotten",      58.57, 63.04, NA,    59.46,
  25, "Norrbotten",        59.14, 62.84, NA,    60.72,
  99, "Riket",             53.59, 55.42, 56.50, 54.58
)


library(tidyverse)


# Sortera efter länsvärdet (Riket sist)
df_plot <- df %>%
  filter(Länsnamn != "Riket") %>%
  arrange(Län) %>%
  bind_rows(filter(df, Länsnamn == "Riket"))

# Position för vertikal linje
riket_pos <- which(df_plot$Länsnamn == "Riket")
line_pos  <- which(df_plot$Län >= 54.58)[1] - 0.5

# Omforma till långt format
plot_data <- df_plot %>%
  pivot_longer(
    cols = c(Landsbygdskommuner,
             Blandade_kommuner,
             Storstadskommuner,
             Län),
    names_to = "Kategori",
    values_to = "Värde"
  )

# Färger
farger <- c(
  "Landsbygdskommuner" = "#B57EDC",
  "Blandade_kommuner"  = "#BFBFBF",
  "Storstadskommuner"  = "#FF00FF",
  "Län"                = "#000000"
)

# Diagram
ggplot(plot_data,
       aes(x = factor(Länsnamn, levels = df_plot$Länsnamn),
           y = Värde,
           colour = Kategori)) +
  
  geom_point(
    aes(shape = Kategori,
        size  = Kategori)
  ) +
  
  scale_colour_manual(values = farger) +
  
  scale_shape_manual(values = c(
    "Landsbygdskommuner" = 16,
    "Blandade_kommuner"  = 16,
    "Storstadskommuner"  = 16,
    "Län"                = 95
  )) +
  
  scale_size_manual(values = c(
    "Landsbygdskommuner" = 1.8,
    "Blandade_kommuner"  = 1.8,
    "Storstadskommuner"  = 1.8,
    "Län"                = 5
  )) +
  
  labs(x = NULL, y = NULL) +
  
  coord_cartesian(ylim = c(40, 65)) +
  
  theme_minimal(base_size = 8) +
  theme(
    legend.title = element_blank(),
    legend.position = "bottom",
    legend.justification = "center",
    legend.direction = "horizontal",
    axis.text.x = element_text(
      angle = 90,
      vjust = 0.5,
      hjust = 1
    ),
    panel.grid.minor = element_blank(),
    panel.grid.major.x = element_line(
      colour = "grey80",
      linewidth = 0.3
    ),
    panel.grid.major.y = element_line(
      colour = "grey85",
      linewidth = 0.3
    )
  )

