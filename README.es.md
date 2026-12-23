# turnero

[English](README.md) · Español

**Una cola de trabajos para Node.js que vive en el PostgreSQL que ya tienes.** Sin Redis ni otro servicio, y los trabajos se pueden encolar dentro de tus propias transacciones.

> El nombre viene del aparato que entrega turnos en un banco o una clínica: cada persona recibe un solo número y la atienden una vez.

```ts
const turnero = new Turnero({ pool });
await turnero.migrate();

await turnero.add('enviar-correo', { para: 'ana@example.com' });

turnero.work('enviar-correo', async (job) => {
  await correo.enviar(job.data.para);
});
```

## Por qué una cola en Postgres

Guardar un pedido y encolar su correo en otro sistema tiene un hueco: si el proceso se cae entre los dos pasos, el pedido existe pero el correo nunca sale. Con turnero el trabajo es una fila de la misma base, así que se guarda o se deshace **junto** con tus datos:

```ts
await client.query('BEGIN');
const pedido = await client.query('INSERT INTO pedidos ... RETURNING id');
await turnero.add('enviar-correo', { pedidoId: pedido.rows[0].id }, { db: client });
await client.query('COMMIT'); // las dos filas o ninguna
```

## Instalación

Necesita Node.js 20 o más nuevo y PostgreSQL 14 o más nuevo. Todavía no está en npm; se instala desde el código:

```bash
git clone https://github.com/eliasgdev/turnero.git
cd turnero && npm install && npm run build
```

## Encolar

```ts
await turnero.add('achicar-foto', { archivo: 'fotos/1.jpg' }, {
  priority: 10,         // los números altos salen primero
  delayMs: 60_000,      // o runAt: new Date(...)
  maxAttempts: 3,       // 5 si no se indica
  key: 'fotos/1.jpg',   // no se repite mientras haya uno igual pendiente o en curso
});
```

`add` devuelve el id del trabajo. Si la clave ya estaba en uso, devuelve el id del que ya existe.

## Procesar

```ts
const worker = turnero.work('achicar-foto', async (job) => {
  console.log(job.id, job.data, `intento ${job.attempt} de ${job.maxAttempts}`);
  // si lanza un error, se reintenta
}, {
  concurrency: 5,       // trabajos a la vez; 1 si no se indica
  leaseSeconds: 300,    // cuánto puede tardar antes de darlo por perdido
  heartbeat: true,      // renueva ese plazo mientras el trabajo corre
});

process.on('SIGTERM', () => turnero.close()); // espera a los que están en curso
```

Los reintentos esperan cada vez más, con un tiempo al azar para que no vuelvan todos juntos. Al agotar los intentos, el trabajo queda «muerto» con su último error.

## Trabajos muertos

```ts
for (const job of await turnero.listDead('achicar-foto')) {
  console.log(job.id, job.lastError);
  await turnero.retry(job.id);
}
await turnero.purgeDead({ olderThan: new Date('2026-01-01') });
```

También desde la terminal, con `DATABASE_URL` definida:

```bash
node dist/cli.js stats
node dist/cli.js dead achicar-foto
node dist/cli.js retry 1042 1043
```

## Lo que garantiza

- Cada trabajo se entrega **al menos una vez**. Si un proceso termina el trabajo y se cae antes de anotarlo, el trabajo se repite. Escribe tu función para que repetirla no haga daño.
- Dos procesos no toman el mismo trabajo a la vez, salvo que uno supere su plazo sin renovarlo. En ese caso su resultado tardío se descarta.
- Los trabajos que salen bien se borran.

## Detrás de PgBouncer

Los avisos inmediatos usan `LISTEN`, que no funciona con PgBouncer en modo transacción. Crea la cola con `notify: false` y los procesos solo revisarán cada cierto tiempo (`pollIntervalMs`).

La referencia completa de la API está en el [README en inglés](README.md#api).

## Licencia

[MIT](LICENSE) © Elias Gutiérrez
