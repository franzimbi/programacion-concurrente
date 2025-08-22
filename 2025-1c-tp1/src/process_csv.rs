use crate::counter::Counter;
use csv::ReaderBuilder;
use rayon::{
    ThreadPoolBuilder,
    iter::{IntoParallelRefIterator, ParallelBridge, ParallelIterator},
};
use std::{fs, path::PathBuf};

const APP_NAME_POSITION: usize = 2;
const LANGUAGE_POSITION: usize = 4;
const REVIEW_POSITION: usize = 5;
const VOTES_HELPFUL_POSITION: usize = 9;

const EXTENSION_CSV: &str = "csv";

const PATRON: i32 = 103295;
const TOP_GAMES: usize = 3;
const TOP_LANGUAGES: usize = 3;

fn increment_counter(
    counter: &mut Counter,
    app_name: &str,
    language: &str,
    review: &str,
    votes_helpful: u32,
) {
    counter.increment_review_game(
        app_name.to_string(),
        language.to_string(),
        review.to_string(),
        votes_helpful,
    );
    counter.increment_review_language(language.to_string(), review.to_string(), votes_helpful);
}

fn process_csv_file(file: &PathBuf) -> Result<Counter, std::io::Error> {
    let mut reader = ReaderBuilder::new().has_headers(true).from_path(file)?;

    let counter_global = reader
        .records()
        .par_bridge()
        .filter_map(Result::ok)
        .map(|row| {
            let mut local_counter = Counter::new();
            if let (Some(app_name), Some(language), Some(review), Some(votes)) = (
                row.get(APP_NAME_POSITION),
                row.get(LANGUAGE_POSITION),
                row.get(REVIEW_POSITION),
                row.get(VOTES_HELPFUL_POSITION),
            ) {
                match votes.parse::<u32>() {
                    Ok(votes_helpful) => increment_counter(
                        &mut local_counter,
                        app_name,
                        language,
                        review,
                        votes_helpful,
                    ),
                    Err(_) => increment_counter(&mut local_counter, app_name, language, review, 0),
                }
            }
            local_counter
        })
        .reduce(Counter::new, |mut counter1, counter2| {
            counter1.merge_counters(&counter2);
            counter1
        });
    Ok(counter_global)
}

/// Procesa todos los archivos CSV dentro de un directorio y genera el JSON final con las estadisticas encontradas.
///
/// Esta función recorre todos los archivos `.csv` del directorio, analiza cada uno
/// de forma concurrente, y combina los resultados usando una estrategia Fork-Join.
///
/// # Argumentos
///
/// * `path` - ruta del directorio.
/// * `threads` - cantidad de hilos a usar para el procesamiento paralelo.
///
/// # Retorna
///
/// * `Ok(String)` con el contenido JSON generado.
/// * `Err(Box<dyn std::error::Error>)` si hubo errores al leer archivos o construir el JSON.
///
pub fn start_path_analysis(
    path: &str,
    threads: usize,
) -> Result<String, Box<dyn std::error::Error>> {
    let files: Vec<_> = fs::read_dir(path)?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == EXTENSION_CSV))
        .collect();

    let pool = ThreadPoolBuilder::new().num_threads(threads).build()?;

    let final_counter = pool.install(|| {
        files
            .par_iter()
            .filter_map(|file| process_csv_file(file).ok())
            .reduce(Counter::new, |mut final_counter, local_counter| {
                final_counter.merge_counters(&local_counter);
                final_counter
            })
    });

    Ok(final_counter.to_json(PATRON, TOP_GAMES, TOP_LANGUAGES)?)
}
