use serde::Deserialize;
use std::process::Command;
use std::thread;
use std::time::Duration;
use std::{env, fs};

#[derive(Debug, Deserialize)]
struct Config {
    posicion: [i32; 2],
}

fn abrir_terminal(comando: &str, path: &str) {
    #[cfg(target_os = "macos")]
    {
        let full_cmd = format!("cd {} && {}", path, comando);
        Command::new("osascript")
            .arg("-e")
            .arg(format!(
                "tell application \"Terminal\" to do script \"{}\"",
                full_cmd
            ))
            .spawn()
            .expect("No se pudo abrir la terminal en macOS")
            .wait()
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    {
        let full_cmd = format!("cd {} && {}", path, comando);
        // Cambiá por la terminal que tengas si no es gnome-terminal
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
    let args: Vec<String> = env::args().collect();
    let cantidad = if args.len() >= 2 {
        args[1].parse::<usize>().expect("Debe ser un número")
    } else {
        println!("Uso: cargo run --bin main <cantidad_repartidores>");
        return;
    };

    let data =
        fs::read_to_string("configuracion/repartidores.json").expect("No se pudo leer el JSON");
    let repartidores: Vec<Config> = serde_json::from_str(&data).expect("JSON inválido");

    let current_dir = std::env::current_dir().expect("No se pudo obtener el directorio actual");
    let path_str = current_dir.to_str().unwrap();

    // coordinador
    abrir_terminal("cargo run --bin coordinador 2", path_str);
    abrir_terminal("cargo run --bin coordinador 1", path_str);
    abrir_terminal("cargo run --bin coordinador 0", path_str);

    thread::sleep(Duration::from_secs(12));

    let cantidad_a_instanciar = repartidores.len().min(cantidad);

    for (i, r) in repartidores
        .into_iter()
        .take(cantidad_a_instanciar)
        .enumerate()
    {
        let x = r.posicion[0];
        let y = r.posicion[1];
        let cmd = format!("cargo run --bin repartidor {} {} {}", x, y, i);
        abrir_terminal(&cmd, path_str);
    }
}
