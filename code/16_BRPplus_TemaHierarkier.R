
# BRP_plus_TemaHierarkier.R
# SmartArt-liknande temahierarkier per tema (DiagrammeR/grViz).
#
# Bakgrundsbanden (TEMA / ASPEKTER / INDIKATORER) byggs nu med KLUSTER
# i stället för vanliga noder:
#   * Ett kluster ritar en rounded, färgad box runt HELA sin rad och
#     anpassar automatiskt sin storlek efter antalet aspekter/indikatorer -
#     ingen manuell gissning av width/height i tum behövs.
#   * labeljust="l" vänsterjusterar rubriken i bandet.
#   * Standardläge (vansterjustera = FALSE): banden centreras automatiskt
#     i förhållande till varandra - dot centrerar nämligen alltid föräldern
#     över sina barn, så inga extra trick behövs.
#   * Vänsterlåst läge (vansterjustera = TRUE): en osynlig "vänsterstång"
#     av ankarpunkter (left_tema -> left_aspekt -> left_indikator) låser
#     bandens vänsterkanter på samma x-läge.
#   * Likabredda band (likabredd = TRUE): en osynlig vänsterstång OCH en
#     högerstång (right_tema -> right_aspekt -> right_indikator) spänner upp
#     banden mellan samma ytterkanter - alla band blir exakt lika breda,
#     med den bredaste raden (INDIKATORER) som måttstock. Innehållet står
#     fortfarande centrerat i sitt band. Observera: likabredd = TRUE
#     åsidosätter vansterjustera.
#   * newrank=true gör att rankberäkningen struntar i klusterindelningen, så
#     trädkanterna (tema -> aspekt -> indikator) styr raderna som vanligt.
#   * Dot tillåter inte att noder överlappar varandra - därför kan en vanlig
#     nod aldrig ligga "bakom" sin rad. Kluster är rätt verktyg.
#   * Färgerna kommer från organisationens officiella palett: varje nivå får
#     en egen kulör (TEMA = turkos, ASPEKTER = blå, INDIKATORER = lila) med
#     ljus ton som bandfyllnad, mellan som nodfyllnad och mörk som ram/text.
# install.packages(c("dplyr", "glue", "DiagrammeR", "stringr", "tibble"))
library(dplyr)
library(glue)
library(DiagrammeR)
library(stringr)
library(tibble)
df <- tribble(
  ~Tema_namn, ~Aspekt, ~Indikator_namn,
  "Medborgarengagemang och demokratisk delaktighet", "Demokratisk delaktighet",
  "Valdeltagande i det valdistrikt som hade lägst andel röstande i senaste regionvalet, andel (%)",
  "Medborgarengagemang och demokratisk delaktighet", "Engagemang i civilsamhället",
  "Idrottsföreningar med LOK-stöd, antal/10 000 inv",
  "Medborgarengagemang och demokratisk delaktighet", "Upplevd delaktighet",
  "Lågt socialt deltagande",
  "Medborgarengagemang och demokratisk delaktighet", "Upplevd delaktighet",
  "Möjlighet att påverka i skolan",
  "Trygghet och säkerhet", "Upplevd trygghet",
  "Invånare 16-84 år som avstår från att gå ut ensam, andel (%)",
  "Trygghet och säkerhet", "Upplevd trygghet",
  "Elever i åk 8: Känner du dig trygg i skolan? Andel som svarat 'Helt och hållet' eller 'Till stor del', (%)",
  "Trygghet och säkerhet", "Upplevd trygghet",
  "Gymnasieelever i år 2: Känner du dig trygg i skolan? Andel som har svarat 'Helt och hållet' eller 'Till stor del', (%)",
  "Trygghet och säkerhet", "Samhälls- och naturkatastrofer",
  "B12. Antal inträffade och befarade olyckor per 1000 invånare per övergripande händelsetyp, plats och år"
)
# -------------------------------------------------------------
# Organisationens officiella färger (ljus / mellan / mörk per nivå)
# TEMA = turkos, ASPEKTER = blå, INDIKATORER = lila
# -------------------------------------------------------------
farger <- list(
  tema      = list(ljus = "#A5DDE1", mellan = "#02A6A4", mork = "#006D71"),
  aspekt    = list(ljus = "#92C8EF", mellan = "#0076CF", mork = "#004376"),
  indikator = list(ljus = "#C9B8E1", mellan = "#7854BD", mork = "#492069")
)

clean_label <- function(x, width = 30) {
  x |>
    stringr::str_wrap(width = width) |>
    gsub("\n", "\\\\n", x = _) |>   # radbryt -> \n i DOT
    gsub('"', "\\\\\"", x = _) |>   # citattecken -> \"
    gsub("'", '\\\\\'', x = _)      # citattecken -> \'
}

skapa_smartart <- function(data, tema, vansterjustera = FALSE, likabredd = TRUE) {
  df_tema <- data %>% filter(Tema_namn == tema)
  if (nrow(df_tema) == 0) stop("Hittar inget tema som heter: ", tema)
  # Kortnamn för den officiella färgpaletten
  f_tema      <- farger$tema
  f_aspekt    <- farger$aspekt
  f_indikator <- farger$indikator
  # -------------------------------------------------------------
  # Noder
  # -------------------------------------------------------------
  tema_node <- glue('tema [label="{clean_label(tema)}", fillcolor="{f_tema$mellan}", fontcolor="white", color="{f_tema$mork}", penwidth=1.5]')
  aspekt_nodes <- df_tema %>%
    distinct(Aspekt) %>%
    mutate(
      id  = paste0("a", row_number()),
      kod = glue('{id} [label="{clean_label(Aspekt)}", fillcolor="{f_aspekt$mellan}", fontcolor="white", color="{f_aspekt$mork}", penwidth=1.5]')
    )
  # Nyckla indikatorer på paret (Aspekt, Indikator_namn) - inte bara namnet -
  # annars korskopplas aspekter som råkar dela indikatornamn.
  indikator_nodes <- df_tema %>%
    distinct(Aspekt, Indikator_namn) %>%
    mutate(
      id  = paste0("i", row_number()),
      kod = glue('{id} [label="{clean_label(Indikator_namn)}", fillcolor="{f_indikator$mellan}", fontcolor="white", color="{f_indikator$mork}", penwidth=1.5]')
    )
  # -------------------------------------------------------------
  # Kanter
  # -------------------------------------------------------------
  aspekt_edges <- aspekt_nodes %>%
    transmute(kod = glue('tema -> {id} [color="{f_tema$mork}"]'))
  indikator_edges <- df_tema %>%
    left_join(
      aspekt_nodes %>% select(Aspekt, aspekt_id = id),
      by = "Aspekt"
    ) %>%
    left_join(
      indikator_nodes %>% select(Aspekt, Indikator_namn, indikator_id = id),
      by = c("Aspekt", "Indikator_namn")
    ) %>%
    transmute(kod = glue('{aspekt_id} -> {indikator_id} [color="{f_aspekt$mork}"]')) %>%
    distinct(kod)   # undvik dublettkanter om samma rad förekommer flera gånger
  # -------------------------------------------------------------
  # Bakgrundsband: ett kluster per rad.
  # Storleken styrs automatiskt av antalet aspekter/indikatorer.
  # -------------------------------------------------------------
  # Bandets attribut byggs per nivå ur den officiella paletten:
  # ljus ton = bandfyllnad, mörk ton = ram och rubriktext.
  band_attribut <- function(f) {
    paste(
      'style="rounded,filled"',
      paste0('fillcolor="', f$ljus, '"'),
      paste0('color="', f$mork, '"'),
      'penwidth=1.5',
      'fontsize=24',
      paste0('fontcolor="', f$mork, '"'),
      'labeljust="l"',   # rubriken vänsterjusterad i bandet (ta bort för centrerad)
      'margin=14',       # luft runt innehållet (i punkter)
      collapse = " "
    )
  }
  # Osynliga ankarpunkter. Vänsterankare används vid vänsterlåsning eller
  # likabredd, högerankare endast vid likabredd. Annars returneras NULL
  # och c() struntar i dem.
  ankare <- function(namn) {
    if (vansterjustera || likabredd) glue("{namn} [shape=point, style=invis, width=0.001]")
  }
  hoger_ankare <- function(namn) {
    if (likabredd) glue("{namn} [shape=point, style=invis, width=0.001]")
  }
  cluster_tema <- c(
    "subgraph cluster_tema {",
    band_attribut(f_tema),
    'label="TEMA"',
    ankare("left_tema"),
    tema_node,
    hoger_ankare("right_tema"),
    "}"
  )
  cluster_aspekt <- c(
    "subgraph cluster_aspekt {",
    band_attribut(f_aspekt),
    'label="ASPEKTER"',
    ankare("left_aspekt"),
    aspekt_nodes$kod,
    hoger_ankare("right_aspekt"),
    "}"
  )
  cluster_indikator <- c(
    "subgraph cluster_indikator {",
    band_attribut(f_indikator),
    'label="INDIKATORER"',
    ankare("left_indikator"),
    indikator_nodes$kod,
    hoger_ankare("right_indikator"),
    "}"
  )
  # Osynlig vänsterstång (vansterjustera = TRUE eller likabredd = TRUE):
  # låser bandens vänsterkanter på samma x-läge.
  # Osynlig högerstång (likabredd = TRUE): låser bandens högerkanter på samma
  # x-läge - därför blir alla band lika breda som den bredaste raden.
  # Tuning: om en stång hamnar på fel sida, flytta ankarnas definitioner i
  # klusterblocken (först i blocket = vänster, sist = höger).
  vansterstav_edges <- if (vansterjustera || likabredd) c(
    "left_tema -> left_aspekt [style=invis, weight=10]",
    "left_aspekt -> left_indikator [style=invis, weight=10]"
  )
  hogerstav_edges <- if (likabredd) c(
    "right_tema -> right_aspekt [style=invis, weight=10]",
    "right_aspekt -> right_indikator [style=invis, weight=10]"
  )
  # -------------------------------------------------------------
  # Bygg Graphviz-kod
  # -------------------------------------------------------------
  graph_code <- paste(
    c(
      "digraph {",
      'graph [layout=dot, rankdir=TB, nodesep=0.8, ranksep=0.75, newrank=true]',
      'node [shape=box, style=filled, fontname=Helvetica]',
      cluster_tema,
      cluster_aspekt,
      cluster_indikator,
      vansterstav_edges,
      hogerstav_edges,
      aspekt_edges$kod,
      indikator_edges$kod,
      "}"
    ),
    collapse = "\n"
  )
  cat(graph_code)   # skriver ut DOT-koden (bra vid felsökning)
  grViz(graph_code)
}
teman <- unique(df$Tema_namn)
# Standard: banden centreras automatiskt i förhållande till varandra
grafer <- lapply(teman, \(x) skapa_smartart(df, x))
names(grafer) <- teman
# Vill du i stället låsa banden åt vänster:
# grafer <- lapply(teman, \(x) skapa_smartart(df, x, vansterjustera = TRUE))
# Vill du ha alla band lika breda som den bredaste raden (INDIKATORER):
# grafer <- lapply(teman, \(x) skapa_smartart(df, x, likabredd = TRUE))
# Visa ett diagram i taget (i RStudio öppnas de i Viewer-fönstret)
grafer[[1]]
grafer[[2]]
grafer[[3]]
grafer[[4]]
grafer[[5]]

# -------------------------------------------------------------
# Export: alla grafer som bade .svg OCH .png i en bestamd path
# install.packages(c("DiagrammeRsvg", "rsvg", "here"))
# -------------------------------------------------------------

library(DiagrammeRsvg)   # export_svg() renderar grViz-objekt till SVG
library(rsvg)            # rsvg_png() konverterar SVG till PNG
library(here)
# Mappen skapas om den inte finns
export_map <- here::here("output")
if (!dir.exists(export_map)) dir.create(export_map, recursive = TRUE)
# Begripliga filnamn: temats namn utan aao, mellanslag och skiljetecken,
# plus lopnummer sa att filerna hamnar i samma ordning som i datat
slugify <- function(x) {
  x |>
    tolower() |>
    gsub("[åä]", "a", x = _) |>
    gsub("ö", "o", x = _) |>
    gsub("[^a-z0-9]+", "-", x = _) |>
    gsub("^-+|-+$", "", x = _)
}
for (i in seq_along(teman)) {
  bas <- file.path(export_map,
                   sprintf("%02d_hierarki_%s", i, slugify(teman[i])))
  # SVG
  writeLines(DiagrammeRsvg::export_svg(grafer[[i]]), paste0(bas, ".svg"))
  # PNG (2400 px bred; hojden anpassas automatiskt, justera vid behov)
  rsvg::rsvg_png(paste0(bas, ".svg"), paste0(bas, ".png"), width = 2400)
}