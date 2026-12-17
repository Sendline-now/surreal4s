package surreal4s.runtime.cats

type CatsStream[F[*]] = [A] =>> fs2.Stream[F, A]
