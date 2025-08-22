use super::autenticador_pagos::AutenticadorDePago;
use super::comensal_communicator::ComensalCommunicator;
use super::gateway_pagos::Pagos;
use super::mensajes::{
    ActualizarEstadoPedido, ConectarARestaurante, ConfirmarConexionEstablecida,
    EnviarCommitAlGateway, FinalizarPedidoConRestaurante, GetRestaurantes, PagoConfirmado,
    RestauranteCercano, ValidarPedidoYTarjeta,
};
use crate::comensal::central_restos::CentralDeRestos;
use crate::common::protocolo::{EstadoPedido, PedidoStruct};
use actix::prelude::*;

/// actor que representa a un comensal, gestiona el ciclo de vida de un pedido y la interaccion con los distintos servicios
///
/// el comensal es el actor principal que coordina todo el proceso de pedido de comida,
/// desde la busqueda de restaurantes cercanos hasta la confirmacion del pago final.
/// mantiene referencias a otros actores especializados como el autenticador de pagos,
/// el comunicador con restaurantes y la central de restaurantes.
///
/// el flujo tipico de un comensal incluye:
/// - inicializacion de componentes auxiliares
/// - busqueda de restaurantes cercanos
/// - seleccion y conexion con un restaurante
/// - validacion y procesamiento del pedido
/// - seguimiento del estado del pedido hasta su entrega
/// - confirmacion del pago
pub struct Comensal {
    /// identificador unico del comensal
    pub id_comensal: i32,
    /// datos del pedido incluyendo posicion y monto
    pub pedido: PedidoStruct,
    /// direccion del actor que maneja la informacion de restaurantes
    pub central: Option<Addr<CentralDeRestos>>,
    /// direccion del actor que maneja la autenticacion de pagos
    pub auth_pago: Option<Addr<AutenticadorDePago>>,
    /// direccion del actor que maneja la comunicacion con restaurantes
    pub communicator: Option<Addr<ComensalCommunicator>>,
}

impl Comensal {
    /// crea una nueva instancia de comensal con los datos iniciales
    ///
    /// inicializa un comensal con su identificador, posicion geografica y monto del pedido.
    /// las referencias a los actores auxiliares se inicializan como none y se establecen
    /// durante el proceso de inicializacion del actor.
    ///
    /// # parametros
    ///
    /// * `id_comensal` - identificador unico del comensal
    /// * `x` - coordenada x de la posicion del comensal
    /// * `y` - coordenada y de la posicion del comensal
    /// * `monto` - cantidad de dinero disponible para el pedido
    pub fn new(id_comensal: i32, x: i32, y: i32, monto: i32) -> Self {
        Self {
            id_comensal,
            pedido: PedidoStruct {
                x,
                y,
                monto,
                id: id_comensal,
            },
            central: None,
            auth_pago: None,
            communicator: None,
        }
    }
}

impl Actor for Comensal {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        self.init_components(ctx);
        self.buscar_y_conectar_restaurante(ctx);
    }
}
impl Comensal {
    /// inicializa todos los componentes auxiliares necesarios para el funcionamiento del comensal
    ///
    /// crea y configura los actores especializados:
    /// - comunicador para establecer conexiones con restaurantes
    /// - gateway de pagos para procesar transacciones
    /// - autenticador de pagos que coordina con el gateway
    /// - central de restaurantes para consultas de ubicacion
    ///
    /// todos estos actores se inician automaticamente y sus direcciones se almacenan
    /// en los campos correspondientes del comensal.
    fn init_components(&mut self, ctx: &mut Context<Self>) {
        let my_addr = ctx.address();

        let comm = ComensalCommunicator::new(my_addr.clone()).start();
        let comm_clone = comm.clone();
        self.communicator = Some(comm);

        let pagos = Pagos::new().start();
        let auth_pago = AutenticadorDePago {
            pagos: pagos.clone(),
            communicator: comm_clone,
        }
        .start();

        self.auth_pago = Some(auth_pago);

        let central = CentralDeRestos::new().start();
        self.central = Some(central);
    }

    /// busca restaurantes cercanos y gestiona la conexion con uno de ellos
    ///
    /// este metodo implementa el flujo completo de busqueda y seleccion de restaurante:
    /// - consulta a la central de restaurantes por establecimientos cercanos
    /// - muestra la lista de opciones disponibles al usuario
    /// - permite la seleccion interactiva de un restaurante
    /// - inicia el proceso de conexion con el restaurante seleccionado
    ///
    /// si no hay restaurantes cercanos o ocurre un error, detiene la ejecucion
    /// del sistema. utiliza programacion asincrona para manejar las consultas
    /// sin bloquear el actor.
    fn buscar_y_conectar_restaurante(&mut self, ctx: &mut Context<Self>) {
        println!("Buscando restaurantes cercanos...");

        // Clonamos communicator porque lo vamos a mover al async block
        let communicator = self.communicator.clone();

        // Verificamos si central está disponible
        let Some(central) = self.central.as_ref() else {
            println!("[Comensal] Error: no hay conexión con CentralDeRestos");
            ctx.stop();
            System::current().stop();
            return;
        };

        // Clonamos la dirección porque send requiere ownership
        let central = central.clone();
        let x = self.pedido.x;
        let y = self.pedido.y;

        let fut = central
            .send(GetRestaurantes { x, y })
            .into_actor(self)
            .then(move |res, _act, _ctx| {
                async move {
                    if let Ok(cercanos) = res {
                        if cercanos.is_empty() {
                            println!("No hay restaurantes cercanos");
                            return Some(false);
                        }

                        Self::mostrar_restaurantes(&cercanos);
                        match Self::seleccionar_restaurante(&cercanos) {
                            Some(restaurante) => {
                                // println!(
                                //     "[Comensal] Conectador al restaurante {}... con ip {}",
                                //     restaurante.nombre, restaurante.direccion
                                // );
                                Self::conectar_a_restaurante(
                                    &communicator,
                                    &restaurante.nombre,
                                    &restaurante.direccion,
                                );
                            }
                            None => {
                                return Some(false);
                            }
                        }
                    }
                    Some(true)
                }
                .into_actor(_act)
            })
            .map(|res, _act, ctx| {
                if let Some(false) = res {
                    println!("Terminando ejecución");
                    ctx.stop();
                    System::current().stop();
                }
            });

        ctx.spawn(fut);
    }

    /// muestra la lista de restaurantes cercanos encontrados
    ///
    /// presenta al usuario una lista numerada de los restaurantes disponibles
    /// en la zona. cada restaurante se muestra con un indice y su nombre
    /// para facilitar la seleccion posterior.
    fn mostrar_restaurantes(cercanos: &[RestauranteCercano]) {
        println!("Restaurantes cercanos encontrados:");
        for (i, r) in cercanos.iter().enumerate() {
            println!("{}: {}", i, r.nombre);
        }
        println!("\nPor favor, seleccione uno:");
    }

    /// permite seleccionar un restaurante de la lista de cercanos
    ///
    /// lee la entrada del usuario desde stdin y valida que corresponda
    /// a un indice valido dentro de la lista de restaurantes. acepta
    /// numeros enteros que representen posiciones en el array.
    ///
    /// casos especiales:
    /// - entrada "q" termina la ejecucion del sistema
    /// - indices fuera de rango muestran error y retornan none
    /// - entradas no numericas muestran error y retornan none
    ///
    /// # retorna
    ///
    /// * `some(restaurantecercano)` si la seleccion es valida
    /// * `none` si la entrada es invalida o fuera de rango
    fn seleccionar_restaurante(cercanos: &[RestauranteCercano]) -> Option<&RestauranteCercano> {
        let mut input = String::new();
        std::io::stdin()
            .read_line(&mut input)
            .expect("[Comensal] Error leyendo línea");

        let trimmed = input.trim();

        if trimmed == "q" {
            // println!("[Comensal] Se solicitó finalizar.");
            System::current().stop();
        }

        match input.trim().parse::<usize>() {
            Ok(index) if index < cercanos.len() => Some(&cercanos[index]),
            Ok(_) => {
                println!("[Comensal] Índice fuera de rango");
                None
            }
            Err(_) => {
                println!("[Comensal] Entrada inválida");
                None
            }
        }
    }

    /// envia la solicitud de conexion a un restaurante
    ///
    /// utiliza el comunicador para establecer una conexion tcp con el restaurante
    /// seleccionado. envia un mensaje conectararestaurante con la direccion ip
    /// y el identificador del establecimiento.
    ///
    /// si el comunicador no esta inicializado, muestra un mensaje de error
    /// pero no detiene la ejecucion.
    ///
    /// # parametros
    ///
    /// * `communicator` - referencia opcional al actor comunicador
    /// * `nombre` - identificador del restaurante
    /// * `direccion` - direccion ip del restaurante para establecer conexion
    fn conectar_a_restaurante(
        communicator: &Option<Addr<ComensalCommunicator>>,
        nombre: &str,
        direccion: &str,
    ) {
        if let Some(comm_addr) = communicator {
            comm_addr.do_send(ConectarARestaurante {
                direccion: direccion.to_string(),
                id_restaurante: nombre.to_string(),
            });
        } else {
            println!("[Comensal] El comunicador no está inicializado.");
        }
    }

    /// maneja el cambio de estado del pedido y muestra el mensaje correspondiente
    ///
    /// recibe un estado del enum estadopedido y muestra un mensaje descriptivo
    /// al usuario sobre el progreso de su pedido. cada estado representa una
    /// etapa diferente en el proceso de entrega.
    ///
    /// estados manejados:
    /// - inicializado: pedido creado
    /// - preparandopedidoenrestaurante: cocina trabajando en el pedido
    /// - pedidolistoparasolicitarrepartidor: listo para buscar delivery
    /// - tomadoporrepartidor: repartidor asignado
    /// - retirado: pedido recogido del restaurante
    /// - entregado: pedido llegó al destino
    /// - fallido: error en el proceso
    /// - aceptado: repartidor confirmó el pedido
    ///
    /// # parametros
    ///
    /// * `estado` - nuevo estado del pedido
    /// * `id_pedido` - identificador del pedido afectado
    fn manejar_estado(estado: EstadoPedido, id_pedido: i32) {
        match estado {
            EstadoPedido::Inicializado => {
                println!("[Pedido: {}] El pedido fue inicializado.", id_pedido)
            }
            EstadoPedido::PreparandoPedidoEnRestaurante => println!(
                "[Pedido: {}] El restaurante está preparando el pedido.",
                id_pedido
            ),
            EstadoPedido::PedidoListoParaSolicitarRepartidor => println!(
                "[Pedido: {}] El pedido está listo para solicitar un repartidor.",
                id_pedido
            ),
            EstadoPedido::TomadoPorRepartidor => println!(
                "[Pedido: {}] El pedido fue tomado por un repartidor.",
                id_pedido
            ),
            EstadoPedido::Retirado => println!("[Pedido: {}] El pedido fue retirado.", id_pedido),
            EstadoPedido::Entregado => println!("[Pedido: {}] El pedido fue entregado.", id_pedido),
            EstadoPedido::Fallido => println!("[Pedido: {}] El pedido falló.", id_pedido),
            EstadoPedido::Aceptado => println!(
                "[Pedido: {}] El pedido fue aceptado por un repartidor.",
                id_pedido
            ),
            _ => println!("[Pedido: {}] El pedido falló.", id_pedido),
        }
    }
}

/// maneja la confirmacion de que la conexion con el restaurante fue establecida exitosamente
///
/// una vez que el comunicador confirma la conexion tcp con el restaurante,
/// este handler inicia el proceso de validacion del pedido y la tarjeta de pago.
/// envia los datos del pedido al autenticador de pagos para su procesamiento.
///
/// si la validacion es exitosa, el pedido continua su flujo normal.
/// si es rechazada, se finaliza el pedido y se detiene el proceso.
impl Handler<ConfirmarConexionEstablecida> for Comensal {
    type Result = ();

    fn handle(&mut self, msg: ConfirmarConexionEstablecida, ctx: &mut Context<Self>) {
        // println!("[Comensal] Conexion establecida, enviando pedido...");

        let id_comensal = self.id_comensal;
        let costo = self.pedido.monto;
        let auth_pago = self.auth_pago.clone();
        let id_restaurante = msg.id_restaurante;
        let pedido = self.pedido.clone();
        let addr_comensal = ctx.address().clone();

        if let Some(auth_pago_addr) = auth_pago {
            ctx.spawn(
                async move {
                    auth_pago_addr
                        .send(ValidarPedidoYTarjeta {
                            id_pedido: id_comensal,
                            id_restaurante,
                            costo,
                            pedido,
                            addr_comensal,
                        })
                        .await
                }
                .into_actor(self)
                .map(|res, _act, _ctx| match res {
                    Ok(true) => println!("Pedido autorizado."),
                    Ok(false) => {
                        _ctx.address().do_send(FinalizarPedidoConRestaurante);
                        println!("Pedido rechazado.");
                    }
                    Err(e) => println!("[Comensal] Error enviando pedido: {}", e),
                }),
            );
        } else {
            println!("[Comensal] No se pudo enviar el pedido: autenticador no disponible");
        }
    }
}

/// maneja la finalizacion del pedido, detiene la ejecucion del sistema
///
/// este handler se ejecuta cuando el pedido debe ser terminado, ya sea
/// por finalizacion exitosa, cancelacion o error.
impl Handler<FinalizarPedidoConRestaurante> for Comensal {
    type Result = ();

    fn handle(
        &mut self,
        _msg: FinalizarPedidoConRestaurante,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!("Finalizando pedido del comensal {} ", self.id_comensal);
        // En lugar de ctx.stop(), intentamos buscar otro restaurante
        // self.buscar_y_conectar_restaurante(ctx);
        System::current().stop();
    }
}

/// maneja la actualizacion del estado del pedido y toma acciones segun el nuevo estado
///
/// recibe notificaciones sobre cambios en el estado del pedido y ejecuta
/// la logica correspondiente a cada transicion. estados especiales como
/// "entregado" triggean el proceso de confirmacion de pago, mientras que
/// "fallido" cancela el pedido inmediatamente.
///
/// para el estado "entregado":
/// - envia mensaje al autenticador para confirmar el pago
/// - inicia la finalizacion del pedido
///
/// para el estado "fallido":
/// - muestra mensaje de cancelacion
/// - finaliza el pedido inmediatamente
impl Handler<ActualizarEstadoPedido> for Comensal {
    type Result = ();

    fn handle(&mut self, msg: ActualizarEstadoPedido, ctx: &mut Context<Self>) -> Self::Result {
        Comensal::manejar_estado(msg.estado.clone(), msg.id_pedido);
        if msg.estado == EstadoPedido::Entregado {
            let addr_self = ctx.address();
            self.auth_pago
                .clone()
                .unwrap()
                .do_send(EnviarCommitAlGateway {
                    id_pedido: msg.id_pedido,
                    addr_comensal: addr_self,
                });
            ctx.address().do_send(FinalizarPedidoConRestaurante);
        }
        if msg.estado == EstadoPedido::Fallido {
            println!(
                "[Pedido {}] Estado del pedido fallido, cancelado",
                msg.id_pedido
            );
            ctx.address().do_send(FinalizarPedidoConRestaurante);
        }
    }
}

/// maneja la confirmacion de pago del pedido y finaliza el pedido
///
/// este handler se ejecuta cuando el gateway de pagos confirma que
/// la transaccion fue procesada exitosamente. una vez recibida esta
/// confirmacion, se procede a finalizar completamente el pedido
/// y terminar la ejecucion del comensal.
impl Handler<PagoConfirmado> for Comensal {
    type Result = ();

    fn handle(&mut self, msg: PagoConfirmado, ctx: &mut Context<Self>) {
        println!(
            "Confirmación de pago recibida para pedido {}",
            msg.id_pedido
        );
        ctx.address().do_send(FinalizarPedidoConRestaurante);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::protocolo::EstadoPedido;

    #[test]
    fn test_new_comensal() {
        let comensal = Comensal::new(1, 2, 3, 4);

        assert_eq!(comensal.id_comensal, 1);
        assert_eq!(comensal.pedido.id, 1);
        assert_eq!(comensal.pedido.x, 2);
        assert_eq!(comensal.pedido.y, 3);
        assert_eq!(comensal.pedido.monto, 4);
        assert!(comensal.central.is_none());
        assert!(comensal.auth_pago.is_none());
        assert!(comensal.communicator.is_none());
    }

    #[test]
    fn test_manejar_estado_inicializado() {
        // solo chequea que no panic
        Comensal::manejar_estado(EstadoPedido::Inicializado, 1);
    }

    #[test]
    fn test_manejar_estado_preparando() {
        Comensal::manejar_estado(EstadoPedido::PreparandoPedidoEnRestaurante, 1);
    }

    #[test]
    fn test_manejar_estado_listo_repartidor() {
        Comensal::manejar_estado(EstadoPedido::PedidoListoParaSolicitarRepartidor, 1);
    }

    #[test]
    fn test_manejar_estado_tomado() {
        Comensal::manejar_estado(EstadoPedido::TomadoPorRepartidor, 1);
    }

    #[test]
    fn test_manejar_estado_retirado() {
        Comensal::manejar_estado(EstadoPedido::Retirado, 1);
    }

    #[test]
    fn test_manejar_estado_entregado() {
        Comensal::manejar_estado(EstadoPedido::Entregado, 1);
    }

    #[test]
    fn test_manejar_estado_fallido() {
        Comensal::manejar_estado(EstadoPedido::Fallido, 1);
    }

    #[test]
    fn test_manejar_estado_aceptado() {
        Comensal::manejar_estado(EstadoPedido::Aceptado, 1);
    }

    #[test]
    fn test_mostrar_restaurantes() {
        let restaurantes = vec![
            RestauranteCercano {
                nombre: "a".to_string(),
                direccion: "1".to_string(),
            },
            RestauranteCercano {
                nombre: "b".to_string(),
                direccion: "2".to_string(),
            },
        ];
        Comensal::mostrar_restaurantes(&restaurantes);
    }

    #[test]
    fn test_conectar_a_restaurante_sin_communicator() {
        let communicator = None;
        Comensal::conectar_a_restaurante(&communicator, "test restaurant", "localhost:8080");
    }

    #[actix::test]
    async fn test_finalizar_pedido_con_restaurante() {
        let comensal = Comensal::new(1, 0, 0, 2);
        let addr = comensal.start();

        let msg = FinalizarPedidoConRestaurante;
        addr.do_send(msg);
    }

    #[actix::test]
    async fn test_pago_confirmado() {
        let comensal = Comensal::new(1, 0, 0, 2);
        let addr = comensal.start();

        let msg = PagoConfirmado { id_pedido: 1 };

        addr.do_send(msg);
    }
}
