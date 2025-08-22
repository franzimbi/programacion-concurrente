use super::mensajes::{GetRestaurantes, RestauranteCercano};
use actix::prelude::*;
use serde::Deserialize;
use std::fs;

/// actor que mantiene la informacion de los restaurantes disponibles y permite consultarlos segun cercania
///
/// este actor funciona como un registro centralizado de restaurantes que pueden ser consultados
/// mediante su ubicacion geografica. utiliza coordenadas enteras para representar posiciones
/// y calcula la distancia manhattan para determinar la cercania.
///
/// los datos de los restaurantes se cargan desde un archivo json al momento de la inicializacion
/// y se mantienen en memoria durante toda la vida del actor.
pub struct CentralDeRestos {
    /// lista de restaurantes con su nombre, posicion y direccion
    ///
    /// cada elemento de la tupla contiene:
    /// - string: nombre del restaurante
    /// - (i32, i32): coordenadas x, y de la posicion
    /// - string: direccion completa del restaurante
    pubs: Vec<(String, (i32, i32), String)>,
}

/// representa un restaurante con nombre, posicion y direccion
///
/// esta estructura se utiliza para deserializar los datos del archivo json
/// de configuracion de restaurantes.
#[derive(Debug, Deserialize)]
struct Restaurante {
    /// nombre identificatorio del restaurante
    nombre: String,
    /// coordenadas geograficas representadas como tupla de enteros
    posicion: (i32, i32),
    /// direccion fisica completa del establecimiento
    direccion: String,
}

impl Default for CentralDeRestos {
    fn default() -> Self {
        Self::new()
    }
}

impl CentralDeRestos {
    /// crea una nueva instancia cargando los restaurantes desde un archivo json
    ///
    /// lee el archivo ubicado en "configuracion/restaurantes.json" y parsea su contenido
    /// para construir la lista interna de restaurantes. el archivo debe contener un array
    /// json con objetos que tengan los campos: nombre, posicion y direccion.
    ///
    /// # panics
    ///
    /// esta funcion provocara panic si:
    /// - no se puede leer el archivo json
    /// - el contenido del archivo no tiene formato json valido
    /// - la estructura json no coincide con la esperada
    pub fn new() -> Self {
        let data = fs::read_to_string("configuracion/restaurantes.json")
            .expect("No se pudo leer el archivo JSON");

        let restaurantes: Vec<Restaurante> =
            serde_json::from_str(&data).expect("Error al parsear el JSON");

        let pubs = restaurantes
            .into_iter()
            .map(|r| (r.nombre, r.posicion, r.direccion))
            .collect();

        Self { pubs }
    }
}

impl Actor for CentralDeRestos {
    type Context = Context<Self>;
}

/// maneja la consulta de restaurantes cercanos segun una posicion dada
///
/// recibe un mensaje getrestaurantes con coordenadas x, y y devuelve todos los restaurantes
/// que se encuentren dentro de un radio de distancia manhattan de 20 unidades.
///
/// la distancia manhattan se calcula como la suma de las diferencias absolutas
/// de las coordenadas: |x1 - x2| + |y1 - y2|
///
/// retorna una lista de restaurantecercano que contiene solo el nombre y direccion
/// de los establecimientos que cumplen el criterio de cercania.
impl Handler<GetRestaurantes> for CentralDeRestos {
    type Result = MessageResult<GetRestaurantes>;

    fn handle(&mut self, msg: GetRestaurantes, _: &mut Self::Context) -> Self::Result {
        let cercanos = self
            .pubs
            .iter()
            .filter(|(_, (rx, ry), _)| (rx - msg.x).abs() + (ry - msg.y).abs() <= 20)
            .map(|(nombre, _pos, direccion)| RestauranteCercano {
                nombre: nombre.clone(),
                direccion: direccion.clone(),
            })
            .collect();

        MessageResult(cercanos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::prelude::*;

    // mock de centralDeRestos
    impl CentralDeRestos {
        /// crea una instancia de prueba con datos predefinidos
        ///
        /// esta funcion es exclusiva para testing y proporciona un conjunto
        /// de restaurantes de prueba sin necesidad de leer archivos externos.
        /// los datos incluyen restaurantes en diferentes posiciones para
        /// validar los calculos de distancia.
        pub fn new_with_test_data() -> Self {
            let pubs = vec![
                ("A".to_string(), (0, 0), "1".to_string()),
                ("B".to_string(), (10, 10), "2".to_string()),
                ("C".to_string(), (25, 25), "3".to_string()),
                ("D".to_string(), (5, 5), "4".to_string()),
                ("E".to_string(), (50, 50), "5".to_string()),
            ];
            Self { pubs }
        }
    }

    #[actix::test]
    async fn test_get_restaurantes_cercanos() {
        let central = CentralDeRestos::new_with_test_data().start();

        let result = central.send(GetRestaurantes { x: 0, y: 0 }).await;

        assert!(result.is_ok());
        let cercanos = result.unwrap();

        assert_eq!(cercanos.len(), 3);

        let nombres: Vec<&String> = cercanos.iter().map(|r| &r.nombre).collect();
        assert!(nombres.contains(&&"A".to_string()));
        assert!(nombres.contains(&&"B".to_string()));
        assert!(nombres.contains(&&"D".to_string()));
    }

    #[actix::test]
    async fn test_get_restaurantes_sin_cercanos() {
        let central = CentralDeRestos::new_with_test_data().start();

        let result = central.send(GetRestaurantes { x: 100, y: 100 }).await;

        assert!(result.is_ok());
        let cercanos = result.unwrap();
        assert_eq!(cercanos.len(), 0);
    }

    #[actix::test]
    async fn test_get_restaurantes_en_limite() {
        let central = CentralDeRestos::new_with_test_data().start();

        let result = central.send(GetRestaurantes { x: 5, y: 5 }).await;

        assert!(result.is_ok());
        let cercanos = result.unwrap();

        assert_eq!(cercanos.len(), 3);
    }

    #[test]
    fn test_distancia() {
        let pos1: (i32, i32) = (0, 0);
        let pos2: (i32, i32) = (10, 10);

        let distancia = (pos1.0 - pos2.0).abs() + (pos1.1 - pos2.1).abs();
        assert_eq!(distancia, 20);

        let pos3: (i32, i32) = (5, 5);
        let distancia2 = (pos1.0 - pos3.0).abs() + (pos1.1 - pos3.1).abs();
        assert_eq!(distancia2, 10);
    }

    #[test]
    fn test_filtro_distancia() {
        let restaurantes = vec![
            ("A", (0i32, 0i32)),
            ("B", (10i32, 10i32)),
            ("C", (25i32, 25i32)),
            ("D", (5i32, 5i32)),
        ];

        let punto: (i32, i32) = (0, 0);
        let cercanos: Vec<&str> = restaurantes
            .iter()
            .filter(|(_, (rx, ry))| (rx - punto.0).abs() + (ry - punto.1).abs() <= 20)
            .map(|(nombre, _)| *nombre)
            .collect();

        assert_eq!(cercanos.len(), 3);
        assert!(cercanos.contains(&"A"));
        assert!(cercanos.contains(&"B"));
        assert!(cercanos.contains(&"D"));
        assert!(!cercanos.contains(&"C"));
    }

    #[actix::test]
    async fn test_restaurante_cercano_contiene_datos_correctos() {
        let central = CentralDeRestos::new_with_test_data().start();

        let result = central.send(GetRestaurantes { x: 0, y: 0 }).await;

        assert!(result.is_ok());
        let cercanos = result.unwrap();

        // Verificar que los datos están completos
        for restaurante in cercanos {
            assert!(!restaurante.nombre.is_empty());
            assert!(!restaurante.direccion.is_empty());
        }
    }
}
