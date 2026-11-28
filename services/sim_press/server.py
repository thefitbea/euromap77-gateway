import asyncio
import os
import random
from asyncua import Server, ua

OPCUA_ENDPOINT = os.getenv("OPCUA_ENDPOINT", "opc.tcp://0.0.0.0:4840/euromap77/imm01/")
NAMESPACE_URI = os.getenv("NAMESPACE_URI", "http://euromap.org/euromap77/imm01")
MACHINE_ID = os.getenv("MACHINE_ID", "IMM-01")
CYCLE_INTERVAL_S = float(os.getenv("CYCLE_INTERVAL_S", "2.0"))


async def main() -> None:
    server = Server()
    await server.init()
    server.set_endpoint(OPCUA_ENDPOINT)
    server.set_server_name("EUROMAP 77 Simulated Injection Molding Machine")

    idx = await server.register_namespace(NAMESPACE_URI)
    objects = server.nodes.objects

    imm = await objects.add_object(idx, MACHINE_ID)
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
    print(f"[sim_press] Starting OPC UA server at {OPCUA_ENDPOINT} (ns={idx})")
    async with server:
        while True:
            cycle += 1
            roll = random.random()

            if roll < 0.08:
                # Inject occasional out-of-bounds/fault payload for DLQ testing
                status = "DATA_FAULT"
                weight = -5.0
                melt = 236.0
                mold = 55.0
                press = 1140.0
                ctime = 14.1
            elif roll < 0.18:
                # Inject occasional machine alarm with valid telemetry
                status = "ALARM"
                weight = round(random.uniform(41.2, 43.8), 2)
                melt = round(random.uniform(248.0, 255.0), 1)
                mold = round(random.uniform(54.0, 58.0), 1)
                press = round(random.uniform(1280.0, 1360.0), 1)
                ctime = round(random.uniform(14.5, 16.0), 2)
            else:
                status = "RUNNING"
                weight = round(random.uniform(41.8, 43.2), 2)
                melt = round(random.uniform(232.0, 238.0), 1)
                mold = round(random.uniform(53.0, 57.0), 1)
                press = round(random.uniform(1120.0, 1190.0), 1)
                ctime = round(random.uniform(13.8, 14.6), 2)

            await v_cycle.write_value(cycle, ua.VariantType.Int64)
            await v_status.write_value(status)
            await v_weight.write_value(weight)
            await v_melt.write_value(melt)
            await v_mold.write_value(mold)
            await v_press.write_value(press)
            await v_ctime.write_value(ctime)

            print(f"[sim_press] Cycle {cycle}: status={status}, weight={weight}g")
            await asyncio.sleep(CYCLE_INTERVAL_S)


if __name__ == "__main__":
    asyncio.run(main())
