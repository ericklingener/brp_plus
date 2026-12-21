# 0. Skapa dataframen baserad på din tabell
df_livskvalitet <- data.frame(
  municipality_id = c("01", "03", "04", "05", "06", "07", "08", "09", "10", "12", "13", "14", "17", "18", "19", "20", "21", "22", "23", "24", "25", "00"),
  municipality = c(
    "Region Stockholm", "Region Uppsala", "Region Sörmland", "Region Östergötland", 
    "Region Jönköping", "Region Kronoberg", "Region Kalmar", "Region Gotland", 
    "Region Blekinge", "Region Skåne", "Region Halland", "Västra Götaland", 
    "Region Värmland", "Region Örebro", "Region Västmanland", "Region Dalarna", 
    "Region Gävleborg", "Region Västernorrland", "Region Jämtland", "Region Västerbotten", 
    "Region Norrbotten", "Riket"
  ),
  mean_region_del_final.t_0 = c(
    54.45958595, 51.06747446, 32.77304913, 49.69979985, 55.08114717, 43.7668384, 
    47.34399668, 51.42530288, 46.36631424, 40.86830527, 64.29569005, 52.12268005, 
    43.08119221, 44.8627058,  40.96901919, 48.37512404, 42.01660992, 51.17570374, 
    51.28437918, 69.73190519, 64.85878151, 49.79169668
  ),
  mean_region_del_final.t_5 = c(
    55.45848542, 57.695346,   29.00309444, 54.91010691, 52.38120145, 43.12175415, 
    45.28251624, 46.89344097, 52.62442746, 38.05295662, 64.71002338, 48.1521494, 
    40.47287353, 42.30726676, 36.92348695, 42.09430674, 39.43561225, 49.36240522, 
    63.69181454, 64.29976813, 63.13139272, 49.04782997
  ),
  utveckling_pct = c(
    -1.80116616, -11.4877057,  12.9984568,  -9.48879424, 5.15441732,  1.49601914, 
    4.55248649,  9.66417013,  -11.892031,   7.39850173,  -0.64029236, 8.24580148, 
    6.44460958,  6.04018939,   10.9565281,  14.9208237,  6.54483988,  3.67344037, 
    -19.4804237, 8.44814441,   2.7361804,   1.51661494
  )
)



# 1. Ladda in paket
pacman::p_load(ggplot2, ggrepel)

# 2. Import data


# 3. Förbered dynamsika helpers till grafen
riket_x <- df_livskvalitet$mean_region_del_final.t_5[df_livskvalitet$municipality == "Riket"]
riket_y <- df_livskvalitet$utveckling_pct[df_livskvalitet$municipality == "Riket"]

xmin <- min(df_livskvalitet$mean_region_del_final.t_5)
xmax <- max(df_livskvalitet$mean_region_del_final.t_5)
ymin <- min(df_livskvalitet$utveckling_pct)
ymax <- max(df_livskvalitet$utveckling_pct)

# 4. Skapa graf
ggplot(df_livskvalitet, aes(x = mean_region_del_final.t_5, y = utveckling_pct)) +
  # Rita punkter (och gör "Riket" röd för att sticka ut)
  geom_point(aes(color = (municipality == "Riket")), size = 3, show.legend = FALSE) +
  scale_color_manual(values = c("TRUE" = "red", "FALSE" = "#1f4e79")) +
  
  # Kvadranter baserade på Rikets värden
    geom_vline(xintercept = riket_x, color = "#a6b9d0", linewidth = 0.8) +
    geom_hline(yintercept = riket_y, color = "#a6b9d0", linewidth = 0.8) +
    geom_hline(yintercept = 0, color = "red", linewidth = 0.8) +
  
  # Trendlinje
  geom_smooth(method = "lm", se = FALSE, linetype = "dotted", color = "grey40") +
  
  # Etiketter i kvadranternas hörn
  annotate(
    "text",
    x = -Inf,
    y = Inf,
    label = "Catching\nup",
    hjust = -0.1,
    vjust = 1.1,
    fontface = "italic",
    color = "grey70",
    size = 5
  ) +
  
  annotate(
    "text",
    x = Inf,
    y = Inf,
    label = "Moving\nahead",
    hjust = 1.1,
    vjust = 1.1,
    fontface = "italic",
    color = "grey70",
    size = 5
  ) +
  
  annotate(
    "text",
    x = -Inf,
    y = -Inf,
    label = "Falling\nbehind",
    hjust = -0.1,
    vjust = -0.1,
    fontface = "italic",
    color = "grey70",
    size = 5
  ) +
  
  annotate(
    "text",
    x = Inf,
    y = -Inf,
    label = "Losing\nmomentum",
    hjust = 1.1,
    vjust = -0.1,
    fontface = "italic",
    color = "grey70",
    size = 5
  ) +

    
  # Textetiketter som inte krockar
  geom_text_repel(aes(label = municipality), size = 3.5, max.overlaps = Inf) +
  
  # Luft runt grafen
  scale_x_continuous(expand = expansion(mult = 0.1)) +
  scale_y_continuous(expand = expansion(mult = 0.1)) +
  
  # Formatering av axlar
  labs(
    title = "Utveckling av livskvalitet i Sveriges regioner",
    x = "Livskvalitet index år t-5 \n (mean_region_del_final.t_5)", 
    y = "Livskvalitet, mellan år t-5 och år t (%) \n (utveckling_pct)", 
    caption = "Källa: Exempelkälla. Avser år t och t-5."
  ) +
  theme_minimal()
