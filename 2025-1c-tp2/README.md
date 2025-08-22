  [![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/YmMajyCa)


# TP2

### Comandos de ejecución

## Comensal

```
cargo run --bin comensal <posicion_x> <posicion_y>
```

## Restaurante

```
cargo run --bin comensal <nombre_de_restaurante>
```
Los nombres de los restaurantes disponibles se encuentran en el archivo configuracion/restaurantes.json

## Coordinador

```
cargo run --bin coordinador <id_coordinador>
```

## Repartidor

```
cargo run --bin repartidor <posicion_x> <posicion_y> <id>
```

## Diseño general

El sistema simula un ecosistema distribuido de pedidos de comida, donde múltiples comensales consultan y solicitan pedidos a restaurantes cercanos, los cuales se comunican con repartidores para realizar la entrega.

Las aplicaciones principales son:

- Comensal
- Restaurante
- Repartidor
- Coordinador distribuido de repartidores

El sistema está diseñado con concurrencia y comunicación basada en actores, usando `Actix` para actores locales y `Tokio` para comunicación asíncrona. La comunicación entre procesos se realiza mediante TCP.

---

## Diagrama de procesos y comunicacion

---
## Entidades

### 1. `Comensal`

**Finalidad:** Representa a un usuario que desea realizar un pedido de comida.

![Diagrama de comensal](imagenes/comensalFinal.png)

**CentralRestaurantesActor**: Es el encargado de la busqueda de restaurantes cercanos por ubicacion

```rust
struct CentralRestaurantesActor {
    restos:  Vec<(String, (i32, i32), String)>
}
```
`Mensajes que recibe`:
 - GetRestaurantes: Solicitud para buscar los restaurantes cercanos por ubicacion. Retorna los restaurantes encontrados.

---
**ComnesalActor**: Se encarga de gestionar el pedido del comensal, donde maneja las ubicaciones de los restaurantes cercanos, la solicitud de realizar un pedido y la actualizacion de los estados.
```rust
struct ComensalActor {
    id_comensal: i32,
    pedido: PedidoStruct,
    central: Addr<CentralDeRestos>,
    auth_pago: Addr<AutenticadorDePago>,
    communicator: Addr<ComensalCommunicator>
}
```
`Mensajes que envia:`
- FinalizarPedidoConRestaurante: Se lo envia a el mismo para finalizar el pedido una vez que re realizo el pago o cuando se recibe un estado Fallido.
- EnviarCommitAlGateway: Una vez que recibe el pedido con estado Entregado, el comensal envia al Autenticador de Pagos este mensaje para que pueda realizar la fase 2 del commit con el Gateway de Pagos y se cobre el pedido.
- ConectarARestaurante: Una vez encontrado el restaurante solicitado, envia este mensaje al ComensalCommunicator para establecer la conexion con el restaurante

`Mensajes que recibe`
- ConfirmarConexionEstablecida: Recibe la confirmacion de que se pudo conectar exitosamente al restaurante seleccionado. A partir de ello, solicita al Autenticador de Pagos validar la realizacion del pedido.
- FinalizarPedidoConRestaurante: Lo recibe cuando se detecta que se desconecto el restaurante o que se finalizo correctamente la entrega del pedido.
- ActualizarEstadoPedido: Recibe una actualizacion de estado del pedido y la imprime por pantalla.
- PagoConfirmado: Lo recibe una vez que se realizo el pago en el Gateway de pagos y finaliza el pedido con el restaurante.

---
**Pagos:** Se encarga de validar la tarjeta y cobrar el pedido. 
```rust
struct Pagos {
    HashMap<i32, Estado>,
}
```

`Mensajes que recibe:`
- ValidarTarjeta: Fase 1 [PREPARE] del commit de 2 fases, donde se le solicita validar la tarjeta. Esto devuelve un booleano aleatorio.
- CommitTarjeta: Fase 2 [COMMIT] del commit de 2 fases, donde se realiza el cobro del pedido una vez que es entregado.
- AbortarTarjeta: Fase 2 [ABORT] del commit de 2 fases, en caso de que el Gateway de pagos o el restaurante no hayan aceptado el pedido, se aborta.

---
**AutenticadorPagosActor:** Es el encargado de gestionar el commit de 2 fases entre el Comensal - Gateway de pagos - Restaurante. 
```rust
struct AutenticadorDePago {
    pagos: Addr<Pagos>,
    communicator: Addr<ComensalCommunicator>,
}
```
`Mensajes que envia:`
- ValidarTarjeta: Fase 1 [PREPARE] del commit de 2 fases, donde se le solicita al Gateway de Pagos validar la tarjeta.
- ValidarConRestaurantePedido: Fase 1 [PREPARE] del commit de 2 fases, donde se le solicita al Restaurante evaluar si toma o no el pedido.
- ConfirmarConRestaurantePedido: Fase 2 [COMMIT] del commit de 2 fases, si se acepto el pedido por parte de las dos entidades, se le indica al Restaurante comenzar con el pedido.
- EnviarAbortarPedido: Fase 2 [COMMIT] del commit de 2 fases, si alguna de las dos entidades rechazo el pedido o la tarjeta, se le comunica al Restaurante abortar el pedido pendiente.
- AbortarTarjeta:  Fase 2 [COMMIT] del commit de 2 fases, si alguna de las dos entidades rechazo el pedido o la tarjeta,se le comunica al Gateway de Pagos abortar el cobro pendiente.

`Mensajes que recibe:`
- ValidarPedidoYTarjeta: Recibe este mensaje por parte del comensal, para validar la solicitud de un pedido con su tarjeta de pago. El autenticador procede a realizar el commit de 2 fases, solicitando al Gateway de Pagos validar la tarjeta y al Restaurante evaluar si toma el pedido o no. Espera a dichos resultados para realizar la fase 2.
- EnviarCommitAlGateway: Lo recibe por parte del comensal una vez que el pedido fue entregado, para realizar el cobro en la tarjeta.

---
**ComensalCommunicator:** Gestiona todas las comunicaciones con las aplicaciones externas
```rust
struct ComensalCommunicator {
    conexion: Arc<Mutex<WriteHalf<TcpStream>>>,
    comensal: Addr<Comensal>,
    pending_requests: Arc<Mutex<HashMap<Uuid, oneshot::Sender<bool>>>>,
}
```
`Mensajes que envia:`
- FinalizarPedidoConRestaurante: Comunica al comensal que finalizo su conexion con el restaurante.
- ConfirmarConexionEstablecida: Comunica al comensal que pudo realizar la conexion con el restaurante solicitado.
- ActualizarEstadoPedido: Envia al comensal la actualizacion que recibio del pedido.

`Mensajes que recibe:`
- ConectarARestaurante: Recibe la direccion IP de un restaurante para establecer una conexion TCP. En caso de que falle o se conecte exitosamente, se lo comunica al comensal. Lanza a su vez un hilo que procedera a recibir todos los mensajes TCP recibidos. 
- ConfirmarConRestaurantePedido: Recibe por parte del Autenticador de pagos la confirmacion para el restaurante de realizar el pedido.
- ValidarConRestaurantePedido: Recibe por parte del Autenticador de pagos solicitar la validacion al restaurante del pedido.
- EnviarAbortarPedido: Recibe por parte del Autenticador de pagos comunicar al restaurante abortar el pedido.
- ActualizacionEstado: Mensaje que recibe de una aplicacion externa con la actualizacion del estado del pedido.
- RespuestaDisponibilidad: Mensaje que recibe del restaurante con la respuesta a si esta disponible para tomar o no el pedido.


---
### 2. `Restaurante`

**Finalidad:** Representa un restaurante que recibe pedidos y los entrega al repartidor.

![Diagrama de restaurante](imagenes/restauranteFinal.png)

**PedidosReceiver:** Es un coordinador de los pedidos solicitados. Recibe los pedidos. Es parte del commit de 2 fases de un pedido, donde se encarga de decidir si lo toma o no, y luego se encarga de crear los actores pedidos una vez que se confirman.
```rust
struct  PedidosReceiver {
    distribuidor: Addr<DistribuidorPedidos>,
    estados: HashMap<i32, Estado>,
    pedidos_en_curso: HashMap<String, Addr<Pedido>>,
    restaurante_info: RestauranteStruct,
}
```
`Mensajes que envia:`
 - FinalizarPedido: Se envia al pedido para finalizar su ejecucion.
 - ResponderSolicitudPedir: Se envia la respuesta de solicitud de disponibilidad para tomar un pedido.

`Mensajes que recibe:`
- ValidarPedido: Fase 1 [PREPARE] del commit de 2 fases. Aqui se decide si se tomara o no un pedido.
- CrearNuevoPedido: Fase 2 [COMMIT] del commit de 2 fases. Aqui se recibe la confirmacion de que se va a realizar el pedido, entonces se crea el mismo.
- AbortarPedido: Fase 2 [COMMIT] del commit de 2 fases. Aqui se recibe la direccion de abortar el pedido que estaba en estado PREPARE.
- DestruirPedido: Se recibe dado porque se entrego el pedido o porque el pedido fallo en alguna instancia, entonces se destruye.
---
**PedidoActor:** Mantiene el estado de los pedidos. Se encarga de modificarlos cuando se encuentra en estado de preparacion por el restaurante, y luego de modificarlos cuando los toma el repartidor.
```rust
struct  PedidoActor {
    id_cliente: String,
    coordinador: Addr<PedidosReceiver>,
    distribuidor: Addr<DistribuidorPedidos>,
    addr_communicator: Addr<RestauranteSender>,
    pedido: PedidoStruct,
    restaurante_info: RestauranteStruct,
    reintentos_de_repartidor: i32,
    estado: EstadoPedido
}
```
`Mensajes que envia:`
- SolicitarRepartidor: Envia este mensaje al DistribuidorPedidos una vez que se encuentra en estado listo para solicitar un repartidor, y que asi comience la solicitud de un repartidor para el pedido.

`Mensajes que recibe:`
- FinalizarPedido: Recibe este mensaje para finalizar la ejecucion del actor pedido.
- ActualizarEstado: Recibe este mensaje para modificar internamente el estado actual del pedido
- ComunicarCancelacionPedido: En caso de que alguna instancia falle, recibe este mensaje para actualizar el estado del pedido a fallido y finalizar su ejecucion.


---
**DistribuidorPedidos**: Se encarga de gestionar las solicitudes al coordinador de repartidores. Solicita conexion al mismo, solicita repartidores para un pedido y recibe actualizaciones del mismo.
```rust
struct  DistribuidorPedidos {
    addr_communicator: Addr<RestauranteSender>,
    pedidos_en_curso: HashMap<i32, Addr<Pedido>>,
    coordinator_address: String,
    intentos_conexion: usize,
}
```
`Mensajes que envia:`
- ConectarACoordinador: Solicita al RestaurantSender conectarse a una entidad coordinador.
- ActualizarEstado: Envia al pedido la actualizacion del estado que recibio.
- ComunicarCancelacionPedido: Es un mensaje que se envia a el mismo cuando el intento de conexion con el coordinador de repartidores falla. Hace un broadcast a todos los pedidos de que se encuentran en estado fallido.
- ComunicarDireccionDistrbuidor: Le comunica al RestauranteSender su addr para que se puedan comunicar.
- SolicitarRepartidor: Solicita al RestaurantSender que envie una solicitud al coordinador de repartidores para conseguir un repartidor para un pedido.

`Mensajes que recibe`
- ConexionFallida: Recibe este mensaje cuando se solicito la conexion con el coordinador de repartidores al RestaurantSender y no se pudo realizar la misma. Reintenta 4 veces y en caso de no poder conseguirlo, finaliza con la ejecucion del restaurante. En caso de que se haya establecido la conexion y en algun momento se pierda, tambien reintenta pero, si no consigue volver a conectarse, hace un broadcast a todos los pedidos de que se encuentran fallidos.
- SolicitarRepartidor: Recibe este mensaje por parte del pedido. Procede a solicitar un repartidor para dicho pedido.
- ActualizarEstadoPedido: Recibe por parte del RestaurantSender con la actualizacion del estado del pedido.
---
**RestauranteSender**: Se encarga de enviar mensajes a las aplicaciones externas mediante conexiones TCP.
```rust
struct  RestauranteSender {
    conexiones_comensales: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_coordinadores: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    ip_user: String,
    addr_distribuidor: Option<Addr<DistribuidorPedidos>>,
}
```
`Mensajes que envia:`
- ActualizarEstadoPedido: Envia al comensal la actualizacion del pedido
- ConexionFallida: Comunica al distribuidor de pedidos si la conexion con el coordinador de repartidores fallo.

`Mensajes que recibe:`
- RegistrarConexion: Recibe este mensaje para que registre una conexion TCP de un comensal. Guarda la parte de escritura relacionada a la ip del comensal para poder enviarle mensajes.
- ComunicarDireccionDistrbuidor: Lo recibe para almacenar internamente la direccion del distribuidor de pedidos para poder comunicarse.
- ResponderSolicitudPedir: Se recibe para comunicar la decision del PedidosReceiver sobre la solicitud de disponibilidad para tomar o no un pedido (commit de 2 fases) al comensal.
- ActualizarEstadoPedido: Se recibe para comunicar la actualizacion del estado del pedido al comensal.
- ConectarACoordinador: Se recibe para comenzar una conexion TCP con el coordinador de repartidores. Lanza un hilo para la recepcion de mensajes del mismo en caso de que la conexion sea exitosa. Registra dicha conexion.
- SolicitarRepartidor: Se recibe para solicitar al coordinador de repartidores un repartidor para el pedido.
- DesconectarCliente: Se recibe ya sea porque el pedido fue entregado exitosamente o porque alguna instancia fallo. Procede a eliminar la conexion con el comensal.
- EnviarIdentificacion: Lo recibe por parte del coordinador de repartidores para que el mismo identifique su conexion como un restaurante.

---
**RestauranteListener**: Se encarga de aceptar conexiones TCP entrantes y recibir los mensajes de la misma.
```rust
struct  RestauranteSender {
    direccion: String,
    pedidos_receiver: Addr<PedidosReceiver>,
    sender: Addr<RestauranteSender>,
}
```
`Mensajes que envia:`
- RegistrarConexion: Le comunica al RestaurantSender que almacene la nueva conexion establecida.
- recibir_loop_comensal: Una vez que la conexion entrante fue establecida, se lanza un hilo para ejecutar la recepcion de mensajes.
- DesconectarCliente: Envia al RestauranteSender este mensaje que indica que el comensal se desconecto.
- DestruirPedido: Envia al PedidosReceiver este mensaje que indica que debe destruir el pedido porque el comensal se desconecto.
- ActualizarEstadoPedido: Envia al RestauranteSender este mensaje que indica que debe comunicar la actualizacion del estado recibida.
- EnviarIdentificacion: Envia al RestauranteSender este mensaje que indica que debe comunicar la identificacion del restaurante.
- ConexionFallida: Comunica al distribuidor de pedidos la conexion fallida con el coordinador de repartidores.
- ValidarPedido: Envia al PedidosReceiver la solicitud de disponibilidad para tomar un pedido
- CrearNuevoPedido: Envia al PedidosReceiver la solicitud de crear un nuevo pedido.
- AbortarPedido: Envia al PedidosReceiver la indicaciond de abortar un pedido pendiente.

`Mensajes que recibe:`
- recibir_loop_comensal: Recibe este mensaje una vez que se registra una nueva conexion con un comensal. El mismo ejecuta la recepcion de mensajes de la conexion TCP.
- SolicitudDisponibilidad: Lo recibe para comunicar la solicitud de validacion de disponibilidad para tomar un pedido.
- ConfirmacionPedido: Lo recibe para comunicar la confirmacion de un pedido a realizar.
- AbortarPedido: Lo recibe para comunicar que es necesario abortar un pedido en espera.
- recibir_loop_coordinador: Lo recibe al lanzar un hilo de ejecucion para recibir los mensajes entrantes de una conexion TCP con el coordinador de repartidores.
- ActualizacionEstado: Lo recibe para comunicar la actualizacion del estado del pedido una vez que se solicito al coordinador un repartidor.
- SolicitudDeIdentificacion: Lo recibe por parte del coordinador de repartidores para comunicar que el restaurante necesita identificarse.
---
### 3. `Repartidor`

**Finalidad:** Representa un repartidor que recibe pedidos decide si entregarlos o no.

![Diagrama de repartidor](imagenes/repartidorFinal.png)
  **Rider:** Se encarga de escuchar y gestionar los mensajes recibidos de aplicaciones externas mediante una conexion TCP.
```rust
struct Rider {
    sender: Addr<RiderSender>,
    id: String,
    user_id: String,
    x: i32,
    y: i32,
    order_id: Option<String>,
    state: RiderState,
}
```
`Mensajes que envia:`
- EnviarIdentificacion: Cuando se inicia el rider, este se identifica ante el coordinador con su IP, ID y posición.
- AceptarOrden: Aceptación de una orden nueva por parte del rider.
- PosicionActualizada: El rider comunica su nueva ubicación al coordinador.
- PedidoRetirado: El rider informa que retiró el pedido.
- PedidoEntregado: El rider avisa que ya entregó el pedido.
`Mensajes que recibe:`
- NuevaOrden: Indica al rider que hay una nueva orden que puede tomar
- OrdenAEntregar: Indica al rider que puede buscar el pedido.
- EnviarIdentificacion: Indica al rider que debe identificarse ante el coordinador.
- OrdenCancelada: Comunica al rider que se cancelo la orden que tomo.

**RiderListener:** Se encarga de escuchar y gestionar los mensajes recibidos de aplicaciones externas mediante una conexion TCP.
```rust
struct RiderListener {
    sender: Addr<RiderSender>,
    rider: Addr<Rider>,
    rider_id: String,
}
```
`Mensajes que envia:`
- RegistrarConexion: Se envía apenas se establece la conexión con el coordinador. Notifica a RiderSender que se puede usar este writer para enviar mensajes al coordinador.
- EnviarIdentificacion:  Envia al rider la solicitud de que se identifique con el coordinador.
- NuevaOrden: Indica que se ha recibido una nueva orden y que el rider puede intentar tomarla.
- OrdenAEntregar: Le da al rider toda la información para realizar la entrega.
- OrdenCancelada: Informa que debe detener la entrega actual.
`Mensajes que recibe:`
- SolicitudDeIdentificacion: El coordinador solicita que el rider se identifique. RiderListener responde enviando un mensaje EnviarIdentificacion al actor Rider
- NuevaOrden: El coordinador anuncia que hay una nueva orden disponible. RiderListener reenvía el mensaje como NuevaOrden al actor Rider, para que intente tomarla.
- OrdenTomada: El rider fue asignado a una orden (es decir, ganó la orden). Se envía un mensaje OrdenAEntregar al actor Rider, que contiene los datos de entrega.
- OrdenCancelada:  La orden que estaba asignada al rider fue cancelada. Se notifica al rider.
- OrdenTomadaPor: Otro rider tomó la orden (el rider actual no fue elegido). Se imprime el mensaje, pero no se envía nada al actor Rider.

  **RiderSender:** Se encarga de escuchar y gestionar los mensajes recibidos de aplicaciones externas mediante una conexion TCP.
```rust
struct RiderSender {
    conexiones_coordinadores: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    rider_id: String,
}
```
`Mensajes que envia:`
- Identificacion: El rider se identifica ante el coordinador informando su ID, IP y ubicación inicial.
- AceptarOrden:  Notificar al coordinador que el rider acepta tomar esa orden.
- ActualizarPosicionRider: Mantiene al coordinador actualizado con el movimiento del rider en tiempo real.
- PedidoRetirado: Actualiza estado del rider.
- PedidoEntregado:  Actualiza estado del rider.
`Mensajes que recibe:`
- RegistrarConexion: Registra la conexion para luego poder enviar mensajes.
- EnviarIdentificacion: Solicitud de identificacion por parte del coordinador de repartidores. Asi, el rider se identifica con el coordinador.
- AceptarOrden: Recibe este mensaje para comunicar que el rider acepta tomar una orden disponible.
- PosicionActualizada:  Recibe este mensaje para reportar la nueva posición del rider en tiempo real.
- PedidoRetirado: Recibe este mensaje para informar que el rider ya tiene el pedido y va en camino.
---

### 4. `Coordinador central repartidores`

**CoordinatorSender:** Se encarga de gestionar el estado de los pedidos, coordinar Repartidores y restaurantes, y manejar la lógica de asignación de pedidos mediante conexiones TCP.
![Diagrama de coordinador](imagenes/coordinadorFinal.png)
```rust
struct CoordinatorSender {
    conexiones_entrantes: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_riders: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    conexiones_restaurantes: HashMap<String, Arc<Mutex<WriteHalf<TcpStream>>>>,
    riders: Arc<Mutex<HashMap<String, Riderinfo>>>,
    orders: Arc<Mutex<HashMap<String, Order>>>,
    lider: bool,
    bully_coordinator: Option<Addr<BullyCoordinator>>,
}
```
`Mensajes que envia:`
- SolicitudDeIndentificacion: Envía a clientes recién conectados para que se identifiquen como rider o restaurante.
- NuevaOrden: Envía a riders dentro del radio de entrega cuando hay un pedido disponible.
- OrdenTomada: Confirma a un rider que aceptó exitosamente un pedido y le proporciona las coordenadas completas.
- OrdenTomadaPor: Informa a un rider que llegó tarde que el pedido ya fue asignado a otro.
- OrdenCancelada: Notifica a riders cuando un pedido es cancelado por el cliente o por desconexión del restaurante.
- ActualizacionEstadoPedido: Envía actualizaciones de estado del pedido a restaurantes (Aceptado, Retirado, Entregado, Fallido).
- Ping: Envía verificaciones de conectividad a riders y restaurantes durante pedidos activos.

`Mensajes que recibe:`
- RegistrarConexion: Recibe cuando un cliente se conecta al puerto 9000. Guarda la conexión TCP y solicita identificación.
- RegistrarIdentificacion: Recibe la respuesta de identificación del cliente (rider/restaurante) y lo clasifica en el HashMap correspondiente.
- EnviarOrden: Recibe solicitud de pedido desde restaurante. Crea la orden, la guarda y la envía a riders en radio.
- AceptarOrdenRider: Recibe cuando un rider acepta un pedido. Verifica disponibilidad y asigna o rechaza.
- EnviarEstadoPedido: Recibe actualizaciones de estado desde riders (Retirado, Entregado, Cancelado) y las propaga.
- ActualizarPosicionRider: Recibe nuevas coordenadas de riders para mantener actualizado el sistema de radio.
- SetLeaderMode: Recibe comando para activar/desactivar modo líder desde BullyCoordinator.
- SetBullyCoordinator: Recibe la dirección del BullyCoordinator para poder enviar backups.
- ActivarBackupEstado: Recibe orden de generar backup de cambio de estado para otros coordinadores.
- ActualizarEstadoPedidoBackup: Recibe backup de estado desde otros coordinadores y lo aplica localmente.
- RecibirOrdenCompleta: Recibe backup completo de pedido desde otros coordinadores.
- EnviarDatosSincronizacion: Recibe solicitud de enviar todos los datos a otro coordinador.
- AplicarSincronizacionCompleta: Recibe datos completos de sincronización y los aplica.
---

**BullyCoordinator:** Se encarga de la elección de líder mediante algoritmo Bully, gestiona la sincronización y backup entre coordinadores, y maneja las conexiones de clientes (Repartidores/Restaurantes) cuando es líder.
```rust
struct BullyCoordinator {
    id: u16,
    leader_id: Arc<Mutex<Option<u16>>>,
    coordinator_sender: Addr<CoordinatorSender>,
    got_ok: Arc<Mutex<bool>>,
    client_listener: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    backup_listener: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}
```
`Mensajes que envia:`

**Mensajes de Control:**

- BullyMessage::Election: Envía a coordinadores con ID mayor para iniciar proceso de elección.
- BullyMessage::Ok: Responde a mensajes de elección de coordinadores con ID menor.
- BullyMessage::Coordinator: Anuncia a todos que se convirtió en el nuevo líder.

**Mensajes de Backup:**

- BackupMessage::EstadoPedido: Envía cambios de estado de pedidos a otros coordinadores.
- BackupMessage::OrdenCompleta: Envía backup completo de pedidos nuevos a otros coordinadores.
- BackupMessage::SolicitudSincronizacion: Solicita datos completos al convertirse en líder.
- BackupMessage::DatosSincronizacion: Envía todos sus datos en respuesta a solicitud de sincronización.

`Mensajes que recibe:`

**Mensajes Internos (desde CoordinatorSender):**

- EnviarBackupAPeers: Recibe orden de distribuir backup a otros coordinadores.
- HandleBullyMessage: Recibe mensajes del algoritmo Bully para procesamiento.
- IsLeader: Recibe consulta sobre si es el líder actual.

**Mensajes de Red (desde otros BullyCoordinators):**

- BullyMessage::Election: Recibe solicitud de elección de coordinador con ID menor.
- BullyMessage::Ok: Recibe respuesta afirmativa a su mensaje de elección.
- BullyMessage::Coordinator: Recibe anuncio de nuevo líder.
- BackupMessage::EstadoPedido: Recibe backup de cambio de estado desde líder.
- BackupMessage::OrdenCompleta: Recibe backup completo de pedido nuevo desde líder.
- BackupMessage::SolicitudSincronizacion: Recibe solicitud de enviar datos completos.
- BackupMessage::DatosSincronizacion: Recibe datos completos para sincronización.

**Mensajes que recibe del cliente (Repartidor/Restaurante):**

- Identificacion: Recibe identificación del cliente (rider/restaurante) y la envía a CoordinatorSender.
- SolicitarRepartidorPedido: Recibe solicitud de pedido desde restaurante y la procesa.
- AceptarOrden: Recibe aceptación de pedido desde rider y la procesa.
- ActualizarPosicionRider: Recibe actualización de posición desde rider.
- PedidoRetirado: Recibe confirmación de retiro de pedido desde rider.
- PedidoEntregado: Recibe confirmación de entrega desde rider.
- OrdenCancelada: Recibe cancelación de pedido desde cliente/restaurante.
---
## Diagrama final

![Diagrama final](imagenes/modeloFinal.png)


## Casos de caida
### Caida del Comensal
En caso de que se caiga el comensal, el Restaurante lo detecta y procede a cancelar el pedido y eliminar la conexion TCP. A su vez, le comunica al coordinador de repartidores que la orden se encuentra cancelada.
### Caida del Restaurante
En caso de que se caiga el restaurante, se procede a comunicarle al comensal que su pedido se encuentra fallido y se finaliza. Por parte del coordinador de repartidores, el mismo envia un mensaje Ping para verificar la existencia del restaurante. En caso de que se haya caido, el coordinador de repartidores procede a avisarle a todos los riders con pedidos de ese restaurante que debe cancelarlos.
### Caida del Coordinador de repartidores
En caso de que se caiga el coordinador, el restaurante lo detecta y procede a intenar reconectarse, si no puede hacerlo, cancela todos los pedidos y se cierra el restaurante. El repartidor tambien intenta reconectarse, en caso de no poder hacerlo, cancela su pedido y se cierra.
### Caida del Repartidor
El coordinador de repartidores hace un ping para verificar su existencia, en caso de no recibir el mensaje, asume que el repartidor esta caido y procede a enviarle al restaurante que se cancelo la orden
## Cambios realizados
* Utilizacion del algoritmo bully para la eleccion del lider
* Separacion de responsabilidades en actores para la comunicacion con aplicaciones externas
* Definiciones de casos de caida
* Creacion de un backup entre coordinadores para soportar caidas
