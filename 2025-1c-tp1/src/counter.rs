use serde::Serialize;
use std::collections::HashMap;

const TOP_REVIEWS_PER_GAME: usize = 3;

/// Estructura que mantiene estadisticas de juegos e idiomas a partir de reviews.
///
/// Guarda info acumulada de juegos e idiomas , incluyendo
/// conteo de reviews, idiomas mas utilizados por los juegos, y las reviews mas votadas.
///
/// Esta estructura tiene funciones que te permiten aumentar las estadisticas de cada uno de estos.

#[derive(Debug, Clone)]
struct Language {
    name: String,
    reviews_count: u32,
    top_most_voted_reviews: Vec<(String, u32)>,
}

#[derive(Debug, Clone)]
struct Game {
    name: String,
    reviews_count: u32,
    top_languages: HashMap<String, u32>,
    most_voted_review_per_languages: HashMap<String, (String, u32)>, // idioma -> (review, votos)
}

#[derive(Debug, Clone)]
pub struct Counter {
    games: HashMap<String, Game>,
    languages: HashMap<String, Language>,
}

#[derive(Serialize)]
struct ResultGame {
    game: String,
    review_count: u32,
    languages: Vec<ResultLanguagesGame>,
}

#[derive(Serialize)]
struct ResultLanguage {
    language: String,
    review_count: u32,
    top_reviews: Vec<ResultReview>,
}

#[derive(Serialize)]
struct Result {
    padron: i32,
    top_games: Vec<ResultGame>,
    top_languages: Vec<ResultLanguage>,
}

#[derive(Serialize)]
struct ResultLanguagesGame {
    language: String,
    review_count: u32,
    top_review: String,
    top_review_votes: u32,
}

#[derive(Serialize)]
struct ResultReview {
    review: String,
    votes: u32,
}

impl Game {
    fn new(name: String) -> Self {
        Game {
            name,
            reviews_count: 0,
            top_languages: HashMap::new(),
            most_voted_review_per_languages: HashMap::new(),
        }
    }
}

impl Counter {
    pub(crate) fn new() -> Self {
        Self {
            games: HashMap::new(),
            languages: HashMap::new(),
        }
    }

    /// Incrementa las estadisticas de un juego en la estructura (exista ya o no).
    ///
    /// Aumenta el contador de reviews del juego, actualiza el conteo de reviews por idioma,
    /// y guarda la review más votada por idioma si es necesario.
    ///
    /// # Argumentos
    ///
    /// * `game` - nombre del juego.
    /// * `language` - idioma de la review.
    /// * `review` - texto de la review.
    /// * `votes_review` - votos de la review.
    pub fn increment_review_game(
        &mut self,
        game: String,
        language: String,
        review: String,
        votes_review: u32,
    ) {
        let game_ptr = self
            .games
            .entry(game.clone())
            .or_insert(Game::new(game.clone()));

        game_ptr.reviews_count += 1; // aumenta la cantidad de reviews del juego
        *game_ptr.top_languages.entry(language.clone()).or_insert(0) += 1;
        Self::update_most_voted_review_per_language(
            &mut game_ptr.most_voted_review_per_languages,
            language,
            review,
            votes_review,
        );
    }

    fn update_most_voted_review_per_language(
        map: &mut HashMap<String, (String, u32)>,
        language: String,
        review: String,
        votes: u32,
    ) {
        map.entry(language)
            .and_modify(|(r, v)| {
                if votes > *v {
                    *r = review.clone();
                    *v = votes;
                }
            })
            .or_insert((review, votes));
    }

    /// Incrementa las estadisticas globales de un idioma.
    ///
    /// Aumenta el contador total de reviews escritas en ese idioma
    /// y guarda la review junto con sus votos.
    ///
    /// # Argumentos
    ///
    /// * `language` - idioma de la review.
    /// * `review` - texto de la review.
    /// * `votes_review` - votos de la review.
    pub fn increment_review_language(
        &mut self,
        language: String,
        review: String,
        votes_review: u32,
    ) {
        let language_ptr = self.languages.entry(language.clone()).or_insert(Language {
            name: language.clone(),
            reviews_count: 0,
            top_most_voted_reviews: Vec::new(),
        });
        language_ptr.reviews_count += 1;
        language_ptr
            .top_most_voted_reviews
            .push((review, votes_review));
    }

    fn merge_games(&mut self, other: &Self) {
        for (game, game_ptr) in &other.games {
            let aux_game = self
                .games
                .entry(game.clone())
                .or_insert(Game::new(game.clone()));

            aux_game.reviews_count += game_ptr.reviews_count; // sumar reviews

            for (language, count) in &game_ptr.top_languages {
                // combina el top idiomas por juego
                *aux_game.top_languages.entry(language.clone()).or_insert(0) += count;
            }
            Self::merge_game_reviews(
                &mut aux_game.most_voted_review_per_languages,
                &game_ptr.most_voted_review_per_languages,
            );
        }
    }

    fn merge_game_reviews(
        this: &mut HashMap<String, (String, u32)>,
        other: &HashMap<String, (String, u32)>,
    ) {
        for (lang, (review, votes)) in other {
            this.entry(lang.clone())
                .and_modify(|(existing_review, existing_votes)| {
                    if votes > existing_votes {
                        *existing_review = review.clone();
                        *existing_votes = *votes;
                    }
                })
                .or_insert((review.clone(), *votes));
        }
    }

    fn merge_languages(&mut self, other: &Self) {
        for (language, language_ptr) in &other.languages {
            let aux_language = self.languages.entry(language.clone()).or_insert(Language {
                name: language.clone(),
                reviews_count: 0,
                top_most_voted_reviews: Vec::new(),
            });

            aux_language.reviews_count += language_ptr.reviews_count; // combina la cantidad de reviews de cada idioma

            aux_language
                .top_most_voted_reviews
                .extend(language_ptr.top_most_voted_reviews.iter().cloned());
        }
    }

    /// Combina dos insrtancias de 'Counter' y lo guardan en el primero.
    ///
    /// # Argumentos
    ///
    /// * `other` - referencia a otro `Counter`.
    pub fn merge_counters(&mut self, other: &Self) {
        self.merge_games(other);
        self.merge_languages(other);
    }

    fn my_sort<K: Ord, V: Ord>(vec: &mut Vec<(&K, &V)>) {
        vec.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    }

    fn top_games_result(&self, games_top: usize) -> Vec<ResultGame> {
        let mut top_n_games: Vec<_> = self.games.values().collect();
        top_n_games.sort_by(|a, b| {
            b.reviews_count
                .cmp(&a.reviews_count)
                .then(a.name.cmp(&b.name))
        });
        top_n_games.truncate(games_top);

        top_n_games
            .iter()
            .map(|game| {
                let mut languages: Vec<_> = game.top_languages.iter().collect();
                Self::my_sort(&mut languages);
                languages.truncate(TOP_REVIEWS_PER_GAME);

                let languages_top = languages
                    .into_iter()
                    .map(|(language, count)| {
                        let (review, votes) =
                            game.most_voted_review_per_languages.get(language).unwrap();
                        ResultLanguagesGame {
                            language: language.clone(),
                            review_count: *count,
                            top_review: review.clone(),
                            top_review_votes: *votes,
                        }
                    })
                    .collect();

                ResultGame {
                    game: game.name.clone(),
                    review_count: game.reviews_count,
                    languages: languages_top,
                }
            })
            .collect()
    }

    fn top_languages_result(&self, languages_top: usize) -> Vec<ResultLanguage> {
        let mut top_n_languages: Vec<_> = self.languages.values().collect();
        top_n_languages.sort_by(|a, b| {
            b.reviews_count
                .cmp(&a.reviews_count)
                .then(a.name.cmp(&b.name))
        });
        top_n_languages.truncate(languages_top);

        top_n_languages
            .iter()
            .map(|language| {
                let mut top_reviews = language.top_most_voted_reviews.clone();

                top_reviews.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

                top_reviews.truncate(10);

                ResultLanguage {
                    language: language.name.clone(),
                    review_count: language.reviews_count,
                    top_reviews: top_reviews
                        .into_iter()
                        .map(|(review, votes)| ResultReview {
                            review: review.clone(),
                            votes,
                        })
                        .collect(),
                }
            })
            .collect()
    }

    /// Serializa el contenido del `Counter` a un String formato Json.
    ///
    /// El JSON incluye el numero del padron, el top de juegos con mas reseñas
    /// (con los idiomas mas frecuentes y mejores reviews por idioma) y
    /// el top de idiomas mas usados (con sus mejores reviews).
    ///
    /// # Argumentos
    ///
    /// * `padron` - padron de alumno.
    /// * `games_top` - cantidad de juegos a incluir en el top.
    /// * `languages_top` - cantidad de idiomas a incluir en el top.
    ///
    /// # Retorna
    ///
    /// Un `Result` con la cadena JSON si fue exitoso, o un error de `serde_json`.
    pub fn to_json(
        &self,
        padron: i32,
        games_top: usize,
        languages_top: usize,
    ) -> serde_json::Result<String> {
        let result = Result {
            padron,
            top_games: self.top_games_result(games_top),
            top_languages: self.top_languages_result(languages_top),
        };
        serde_json::to_string_pretty(&result)
    }
}
