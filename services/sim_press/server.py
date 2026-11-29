import asyncio
import os
import random

from asyncua import Server, ua

OPCUA_ENDPOINT = os.getenv("OPCUA_ENDPOINT", "opc.tcp://0.0.0.0:4840/euromap77/")
NAMESPACE_URI = os.getenv("NAMESPACE_URI", "http://euromap.org/euromap77")
MACHINE_ID = os.getenv("MACHINE_ID", "IMM-01")
PROFILE = os.getenv("PROFILE", "healthy").lower()
CYCLE_INTERVAL_S = float(os.getenv("CYCLE_INTERVAL_S", "2.0"))


def generate_cycle(cycle: int, profile: str) -> tuple[str, float, float, float, float, float]:
    roll = random.random()

    if profile == "faulty":
        if roll < 0.22:
            return "DATA_FAULT", -5.0, 236.0, 55.0, 1140.0, 14.1
        if roll < 0.48:
            return (
                "ALARM",
                round(random.uniform(40.5, 44.5), 2),
                round(random.uniform(249.0, 258.0), 1),
                round(random.uniform(54.0, 59.0), 1),
                round(random.uniform(1300.0, 1400.0), 1),
                round(random.uniform(14.8, 16.5), 2),
            )
    elif profile == "drifting":
        drift_step = (cycle % 25) * 0.45
        if roll < 0.05:
            return "DATA_FAULT", -2.0, 238.0, 55.0, 1150.0, 14.2
        melt = round(234.0 + drift_step + random.uniform(-0.8, 0.8), 1)
        weight = round(42.3 + (drift_step * 0.12) + random.uniform(-0.3, 0.3), 2)
        status = "ALARM" if melt >= 243.5 else "RUNNING"
        return (
            status,
            weight,
            melt,
            round(random.uniform(54.0, 57.5), 1),
            round(1150.0 + (drift_step * 12.0), 1),
            round(random.uniform(14.0, 15.0), 2),
        )
    else:
        if roll < 0.06:
            return "DATA_FAULT", -5.0, 236.0, 55.0, 1140.0, 14.1
        if roll < 0.14:
            return (
                "ALARM",
                round(random.uniform(41.2, 43.8), 2),
                round(random.uniform(248.0, 255.0), 1),
                round(random.uniform(54.0, 58.0), 1),
                round(random.uniform(1280.0, 1360.0), 1),
                round(random.uniform(14.5, 16.0), 2),
            )

    return (
        "RUNNING",
        round(random.uniform(41.8, 43.2), 2),
        round(random.uniform(232.0, 238.0), 1),
        round(random.uniform(53.0, 57.0), 1),
        round(random.uniform(1120.0, 1190.0), 1),
        round(random.uniform(13.8, 14.6), 2),
    )


async def main() -> None:
    server = Server()
    await server.init()
    server.set_endpoint(OPCUA_ENDPOINT)
    server.set_server_name(f"EUROMAP 77 Simulated Press ({MACHINE_ID})")

    idx = await server.register_namespace(NAMESPACE_URI)
    imm = await server.nodes.objects.add_object(idx, MACHINE_ID)
    status_obj = await imm.add_object(idx, "MachineStatus")
    job_obj = await imm.add_object(idx, "ActiveJob")

    v_status = await status_obj.add_variable(idx, "Status", "RUNNING")
    v_melt = await status_obj.add_variable(idx, "MeltTempC", 235.0)
    v_mold = await status_obj.add_variable(idx, "MoldTempC", 55.0)
    v_press = await status_obj.add_variable(idx, "InjectionPressureBar", 1150.0)
    v_cycle = await job_obj.add_variable(idx, "CycleCounter", 0, ua.VariantType.Int64)
    v_weight = await job_obj.add_variable(idx, "ShotWeightG", 42.5)
    v_ctime = await job_obj.add_variable(idx, "CycleTimeS", 14.2)

    for var in (v_status, v_melt, v_mold, v_press, v_cycle, v_weight, v_ctime):
        await var.set_writable()

    cycle = 0
    print(f"[{MACHINE_ID}] Starting OPC UA server ({PROFILE}) at {OPCUA_ENDPOINT}")
    async with server:
        while True:
            cycle += 1
            status, weight, melt, mold, press, ctime = generate_cycle(cycle, PROFILE)
            await v_cycle.write_value(cycle, ua.VariantType.Int64)
            await v_status.write_value(status)
            await v_weight.write_value(weight)
            await v_melt.write_value(melt)
            await v_mold.write_value(mold)
            await v_press.write_value(press)
            await v_ctime.write_value(ctime)
            print(f"[{MACHINE_ID}] Cycle {cycle}: status={status}, weight={weight}g, melt={melt}C")
            await asyncio.sleep(CYCLE_INTERVAL_S)


if __name__ == "__main__":
    asyncio.run(main())
