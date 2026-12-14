defmodule Oban.Cron.ExpressionDstReproTest do
  use ExUnit.Case, async: false

  alias Oban.Cron.Expression, as: Expr

  setup_all do
    Calendar.put_time_zone_database(Tz.TimeZoneDatabase)
    :ok
  end

  test "next_at/2 must never return a timestamp in the past during DST fall-back" do
    expr = Expr.parse!("30,31 1 * * *")
    time = DateTime.shift_zone!(~U[2026-11-01 07:29:00Z], "America/Chicago")

    next = Expr.next_at(expr, time)

    assert DateTime.after?(next, time),
           "next_at(#{time}) returned #{next} which is #{DateTime.diff(next, time)}s in the PAST!"

    assert DateTime.shift_zone!(next, "Etc/UTC") == ~U[2026-11-02 07:30:00Z]
  end

  test "next_at/2 and last_at/2 must not skip valid DST repeated-hour and spring-forward runs" do
    wildcard = Expr.parse!("30 * * * *")
    first_pass = DateTime.shift_zone!(~U[2026-10-25 00:30:00Z], "Europe/London")
    second_pass = DateTime.shift_zone!(~U[2026-10-25 01:30:00Z], "Europe/London")

    assert Expr.now?(wildcard, first_pass)
    assert Expr.now?(wildcard, second_pass)

    assert DateTime.shift_zone!(Expr.next_at(wildcard, first_pass), "Etc/UTC") ==
             ~U[2026-10-25 01:30:00Z]

    at_0120_gmt = DateTime.shift_zone!(~U[2026-10-25 01:20:00Z], "Europe/London")

    assert DateTime.shift_zone!(Expr.last_at(wildcard, at_0120_gmt), "Etc/UTC") ==
             ~U[2026-10-25 00:30:00Z]

    fixed = Expr.parse!("30 1 * * *")
    at_0120_cst = DateTime.shift_zone!(~U[2026-11-01 07:20:00Z], "America/Chicago")

    assert DateTime.shift_zone!(Expr.last_at(fixed, at_0120_cst), "Etc/UTC") ==
             ~U[2026-11-01 06:30:00Z]

    spring = Expr.parse!("30 1 * * *")
    at_0059_gmt = DateTime.shift_zone!(~U[2026-03-29 00:59:00Z], "Europe/London")

    assert DateTime.shift_zone!(Expr.next_at(spring, at_0059_gmt), "Etc/UTC") ==
             ~U[2026-03-29 01:00:00Z]
  end
end
