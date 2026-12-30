package clickhouse4s.runtime.rapid

import rapid.Task

import clickhouse4s.{Backend, ClickHouseClient, Client, Runtime}

import RapidInstances.given

object ClickHouseClientResource:
  def fromBackend[A](backend: Backend)(use: ClickHouseClient[Task, RapidStream] => Task[A]): Task[A] =
    Task(new Client(backend.open(), new Runtime[Task, RapidStream])).flatMap { client =>
      Task.defer(use(client)).guarantee(client.close)
    }
