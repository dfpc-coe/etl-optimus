import { Static, Type, TSchema } from '@sinclair/typebox';
import type { Event, NamedSchema } from '@tak-ps/etl';
import ETL, { SchemaType, handler as internal, local, DataFlowType, InvocationType, SubmitFeatureCollection } from '@tak-ps/etl';
import { fetch } from '@tak-ps/etl';

const DEFAULT_TYPE = 'a-h-G';

const InputSchema = Type.Object({
    OptimusClientID: Type.String(),
    OptimusAPIToken: Type.String(),
    Type: Type.String({
        'default': DEFAULT_TYPE,
        '@widget': 'type',
        'description': 'MIL-STD-2525E Symbol ID or CoT type every device is submitted with'
    }),
    DEBUG: Type.Boolean({
        default: false,
        description: 'Print results in logs'
    })
});

const Position = Type.Object({
    id: Type.Number(),
    latitude: Type.Number(),
    longitude: Type.Number(),
    deviceId: Type.Integer(),
    utcDate: Type.String({ format: 'date-time' }),
    speed: Type.Number(),
    azimuth: Type.Number(),
    altitude: Type.Number(),
    signal: Type.Number(),
    battery: Type.Number(),
    isOn: Type.Boolean(),
    isIdle: Type.Boolean(),
    tanks: Type.Unknown(),
    thermometers: Type.Unknown(),
})

const Device = Type.Object({
    id: Type.Integer(),
    clientId: Type.Integer(),
    pin: Type.String(),
    description: Type.String(),
    utcOffsetMinutes: Type.Integer(),
    extra: Type.Record(Type.String(), Type.String())
});

const OutputSchema = Position;
const SCHEMA_POSITION = 'position';

export default class Task extends ETL {
    static name = 'etl-optimus'
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule ];

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema | Array<NamedSchema>> {
        if (flow !== DataFlowType.Incoming) return Type.Object({});
        if (type === SchemaType.Input) return InputSchema;

        return [{ id: SCHEMA_POSITION, schema: OutputSchema }];
    }

    async control(): Promise<void> {
        const env = await this.env(InputSchema);

        const fc: Static<typeof SubmitFeatureCollection> = {
            type: 'FeatureCollection',
            schema: SCHEMA_POSITION,
            features: []
        };

        const res = await fetch(`https://api3p.optimustracking.com/v1/clients/${env.OptimusClientID}/position/latest`, {
            headers: {
                Accept: 'application/json',
                'api-key': env.OptimusAPIToken
            }
        });

        const positions = await res.typed(Type.Array(Position))

        const devRes = await fetch(`https://api3p.optimustracking.com/v1/clients/${env.OptimusClientID}/devices`, {
            headers: {
                Accept: 'application/json',
                'api-key': env.OptimusAPIToken
            }
        });

        const devices = await devRes.typed(Type.Array(Device))

        const deviceMap = new Map<number, Static<typeof Device>>();
        devices.forEach((device) => {
            deviceMap.set(device.id, device);
        });

        const future = new Date();
        future.setTime(future.getTime() + 172800000);

        for (const position of positions) {
            if (new Date(position.utcDate) < future) {
                const device = deviceMap.get(position.deviceId);
                if (!device) continue;

                fc.features.push({
                    id: String(position.deviceId),
                    type: 'Feature',
                    properties: {
                        type: env.Type || DEFAULT_TYPE,
                        how: 'm-g',
                        callsign: device.description || 'Optimus',
                        speed: position.speed * 0.277778,
                        course: position.azimuth,
                        metadata: position
                    },
                    geometry: {
                        type: 'Point',
                        coordinates: [
                            position.longitude,
                            position.latitude,
                            position.altitude
                        ]
                    }
                });
            }
        }

        await this.submit(fc);
    }
}

await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}): ReturnType<typeof internal> {
    return internal(await Task.init(import.meta.url), event);
}

