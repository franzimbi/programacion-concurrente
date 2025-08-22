use serde::Deserialize;
use std::env;
use std::fs;
use std::process::Command;

#[derive(Debug, Deserialize)]
struct Restaurante {
    nombre: String,
    // posicion: [i32; 2],
    // direccion: String,
}

fn abrir_terminal(comando: &str, path: &str) {
    #[cfg(target_os = "macos")]
    {
        let full_cmd = format!("cd {} && {}", path, comando);
        let escaped_cmd = full_cmd.replace("\"", "\\\"");
        Command::new("osascript")
            .arg("-e")
            .arg(format!(
                "tell application \"Terminal\" to do script \"{}\"",
                escaped_cmd
            ))
            .spawn()
            .expect("No se pudo abrir la terminal en macOS")
            .wait()
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    {
        let full_cmd = format!("cd {} && {}", path, comando);
        Command::new("gnome-terminal")
            .arg("--")
            .arg("bash")
            .arg("-c")
            .arg(format!("{}; exec bash", full_cmd))
            .spawn()
            .expect("No se pudo abrir la terminal en Linux")
            .wait()
            .expect("TODO: panic message");
    }
}

fn main() {
    let data =
        fs::read_to_string("configuracion/restaurantes.json").expect("No se pudo leer el JSON");
    let restaurantes: Vec<Restaurante> = serde_json::from_str(&data).expect("JSON inválido");

    let current_dir = env::current_dir().expect("No se pudo obtener el directorio actual");
    let path_str = current_dir.to_str().unwrap();

    for r in restaurantes.iter() {
        let cmd = format!("cargo run --bin restaurante \"{}\"", r.nombre);
        println!("{}", cmd);
        abrir_terminal(&cmd, path_str);
    }
}
