mod counter;
mod process_csv;

use std::{env, fs::File, io::Write};

fn get_args(args: &[String]) -> Result<(&str, usize, &str), String> {
    let path: &str = match args.get(1) {
        Some(path) => path.as_str(),
        None => return Err("path invalido".into()),
    };

    let threads: usize = match args.get(2) {
        Some(s) => match s.parse::<usize>() {
            Ok(n) if n >= 1 => n,
            _ => rayon::current_num_threads(),
        },
        None => rayon::current_num_threads(),
    };

    let file_out: &str = match args.get(3) {
        Some(file_o) => file_o.as_str(),
        None => return Err("file output invalido".into()),
    };
    Ok((path, threads, file_out))
}

/// Ejecuta el procesamiento en paralelo para los archivos .csv en el directorio especificado
/// en linea de comando, con la cantidad de nucleos especificada y escribiendo
/// el resultado en un archivo especificado.
///
/// Se invoca de la siguiente forma:
/// cargo run <input-path> <num-threads> <output-file-name.json>
///
/// Procesa en paralelo los archivos .csv de este directorio, analizando las estadisticas de
/// los distintos juegos, sus idiomas y votos por review.
///
/// Devuelve en el JSON:
/// El top 10 de juegos con más reseñas:
///      - De cada juego, la cantidad reseñas que obtuvo.
///      - Los 3 idiomas más utilizados para hacer reseñas del juego y la cantidad de reseñas en ese idioma.
///            * Por cada idioma, el texto de la reseña más votada y su cantidad de votos.
///
/// El top 3 de idiomas utilizados para hacer reseñas:
///      - De cada idioma, la cantidad total de reseñas escritas en ese idioma.
///      - El top 10 de reseñas más votadas en ese idioma junto y la cantidad de votos.
///
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args_vec: Vec<String> = env::args().collect();
    let (path, threads, file_out) = match get_args(&args_vec) {
        Ok(args) => args,
        Err(e) => return Err(e.into()),
    };
    if let Ok(content) = process_csv::start_path_analysis(path, threads) {
        let mut file = File::create(file_out)?;
        file.write_all(content.as_bytes())?;
    } else {
        println!("error al leer los csvs!");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::process_csv::start_path_analysis;
    use std::time::Instant;
    #[test]
    fn six_threads_vs_one() {
        let start = Instant::now();
        let _ = start_path_analysis("../../test_data", 1);
        let one_thread_time = start.elapsed();

        let start_2 = Instant::now();
        let _ = start_path_analysis("../../test_data", 6);
        let six_thread_time = start_2.elapsed();

        assert!(
            one_thread_time > six_thread_time,
            "con un thread: {:?}, con 6 threads: {:?}",
            one_thread_time,
            six_thread_time
        );
    }

    #[test]
    fn equal_result() {
        let result_one_thread = start_path_analysis("./test_data", 1).expect("error 1T");
        let result_six_thread = start_path_analysis("./test_data", 6).expect("error 6T");
        assert_eq!(
            result_one_thread, result_six_thread,
            "Los resultados con 1 y 6 hilos no coinciden"
        );
    }
}
