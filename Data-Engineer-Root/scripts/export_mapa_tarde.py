# Gera o CSV do mapa animado: velocidade media dos onibus por hexagono, a cada 5 minutos,
# em UMA tarde de Sao Paulo (escolhe sozinho o dia com mais dados entre 12h e 20h).
# So LE a Silver de posicao. Grava UM arquivo: data/exports/mapa_tarde.csv
# Uso: docker compose run --rm tools python scripts/export_mapa_tarde.py
import math
import os

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")
SP = "America/Sao_Paulo"
HORA_INICIO, HORA_FIM = 12, 20      # tarde: 12h00 ate 19h59 (horario de SP)
HEX_M = 500                         # "raio" de cada hexagono, em metros
MIN_GAP_S, MAX_GAP_S = 20, 300      # intervalo aceito entre dois pontos do mesmo onibus
MAX_VEL = 80                        # acima disso e erro de GPS
MIN_MEDICOES = 3                    # hexagono com menos medicoes nao entra
LAT0 = -23.55                       # latitude de referencia de SP (para converter graus em metros)
KX = 111320 * math.cos(math.radians(LAT0))
KY = 110540


def tarde_local(gps_ts):
    local = pd.to_datetime(gps_ts, utc=True).dt.tz_convert(SP)
    return local, (local.dt.hour >= HORA_INICIO) & (local.dt.hour < HORA_FIM)


def escolher_dia(dataset):
    dias = sorted(set(dataset.to_table(columns=["dt"])["dt"].to_pylist()))
    contagem = {}
    for dt in dias:
        ts = dataset.to_table(columns=["gps_ts"], filter=ds.field("dt") == dt)["gps_ts"].to_pandas()
        contagem[dt] = int(tarde_local(ts)[1].sum())
    print("pontos na tarde, por dia:", contagem)
    return max(contagem, key=contagem.get)


def hexagono(lat, lon):
    """Converte lat/lon para a coordenada (q, r) de uma grade de hexagonos e devolve o centro."""
    x, y = lon * KX, lat * KY
    q = (math.sqrt(3) / 3 * x - y / 3) / HEX_M
    r = (2 / 3 * y) / HEX_M
    cx, cz = q, r
    cy = -cx - cz
    rx, ry, rz = np.round(cx), np.round(cy), np.round(cz)
    dx, dy, dz = np.abs(rx - cx), np.abs(ry - cy), np.abs(rz - cz)
    rx = np.where((dx > dy) & (dx > dz), -ry - rz, rx)
    rz = np.where(~((dx > dy) & (dx > dz)) & ~(dy > dz), -rx - ry, rz)
    q_i, r_i = rx.astype(int), rz.astype(int)
    centro_x = HEX_M * math.sqrt(3) * (q_i + r_i / 2)
    centro_y = HEX_M * 1.5 * r_i
    return q_i, r_i, centro_y / KY, centro_x / KX


def velocidades(df):
    df = df.drop_duplicates(["vehicle_id", "gps_ts"]).sort_values(["vehicle_id", "gps_ts"])
    ant = df.groupby("vehicle_id").shift(1)
    gap = (df["gps_ts"] - ant["gps_ts"]).dt.total_seconds()
    la1, lo1, la2, lo2 = (np.radians(ant["lat"]), np.radians(ant["lon"]),
                          np.radians(df["lat"]), np.radians(df["lon"]))
    a = np.sin((la2 - la1) / 2) ** 2 + np.cos(la1) * np.cos(la2) * np.sin((lo2 - lo1) / 2) ** 2
    dist = 2 * 6_371_000 * np.arcsin(np.sqrt(a))
    out = pd.DataFrame({
        "vehicle_id": df["vehicle_id"], "gps_ts": df["gps_ts"],
        "lat": (df["lat"] + ant["lat"]) / 2, "lon": (df["lon"] + ant["lon"]) / 2,
        "vel_kmh": dist / gap * 3.6, "gap": gap,
    })
    return out[out["gap"].between(MIN_GAP_S, MAX_GAP_S) & out["vel_kmh"].between(0, MAX_VEL)]


def main():
    path = os.path.join(DATA, "silver", "positions")
    dataset = ds.dataset(path, format="parquet", partitioning="hive")
    dia = escolher_dia(dataset)
    print("dia escolhido:", dia)

    cols = ["vehicle_id", "gps_ts", "lat", "lon"]
    df = dataset.to_table(columns=cols, filter=ds.field("dt") == dia).to_pandas()
    df["gps_ts"] = pd.to_datetime(df["gps_ts"], utc=True)
    df = df[tarde_local(df["gps_ts"])[1]].dropna()
    print("pontos de GPS na tarde:", len(df))

    v = velocidades(df)
    q, r, hlat, hlon = hexagono(v["lat"].to_numpy(), v["lon"].to_numpy())
    v = v.assign(hex_q=q, hex_r=r, hex_lat=hlat, hex_lon=hlon,
                 bloco=v["gps_ts"].dt.tz_convert(SP).dt.floor("5min").dt.strftime("%Y-%m-%d %H:%M"))
    mapa = (v.groupby(["bloco", "hex_q", "hex_r", "hex_lat", "hex_lon"])
              .agg(vel_media_kmh=("vel_kmh", "mean"), n_medicoes=("vel_kmh", "size"),
                   n_onibus=("vehicle_id", "nunique"))
              .reset_index())
    mapa = mapa[mapa["n_medicoes"] >= MIN_MEDICOES]
    mapa["vel_media_kmh"] = mapa["vel_media_kmh"].round(1)
    mapa["hex_lat"] = mapa["hex_lat"].round(6)
    mapa["hex_lon"] = mapa["hex_lon"].round(6)

    os.makedirs(os.path.join(DATA, "exports"), exist_ok=True)
    saida = os.path.join(DATA, "exports", "mapa_tarde.csv")
    mapa.to_csv(saida, index=False)
    print("velocidades validas:", len(v), "| linhas no CSV:", len(mapa),
          "| blocos de 5 min:", mapa["bloco"].nunique(), "| hexagonos:", mapa.groupby(["hex_q", "hex_r"]).ngroups)
    print("horario: %s ate %s" % (mapa["bloco"].min(), mapa["bloco"].max()))
    print("arquivo: data/exports/mapa_tarde.csv (%.1f MB)" % (os.path.getsize(saida) / 1024 / 1024))


if __name__ == "__main__":
    main()
# Ajuda a escolher a tarde do mapa: conta, por dia e por hora (horario de SP), os pontos de GPS
# da Silver, os onibus diferentes e quantos intervalos de 5 min tem dados (12 = hora completa).
# So le arquivos Parquet e imprime na tela. NAO grava nada.
# Uso: docker compose run --rm tools python scripts/inspect_afternoon.py
import os

import pandas as pd
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")
SP = "America/Sao_Paulo"
HORAS = range(12, 20)  # 12h ate 19h59


def resumo_do_dia(dataset, dt):
    t = dataset.to_table(columns=["gps_ts", "vehicle_id", "line_code"], filter=ds.field("dt") == dt)
    if t.num_rows == 0:
        return None
    df = t.to_pandas()
    local = pd.to_datetime(df["gps_ts"], utc=True).dt.tz_convert(SP)
    df["hora"] = local.dt.hour
    df["bloco5"] = local.dt.floor("5min")
    df = df[df["hora"].isin(HORAS)]
    if df.empty:
        return None
    g = df.groupby("hora")
    return pd.DataFrame({
        "pontos": g.size(),
        "onibus": g["vehicle_id"].nunique(),
        "linhas": g["line_code"].nunique(),
        "blocos_5min": g["bloco5"].nunique(),
    })


def main():
    path = os.path.join(DATA, "silver", "positions")
    if not os.path.isdir(path):
        print("silver de posicao ainda nao existe")
        return
    dataset = ds.dataset(path, format="parquet", partitioning="hive")
    dias = sorted(set(dataset.to_table(columns=["dt"])["dt"].to_pylist()))
    print("dias na silver:", dias)
    for dt in dias:
        r = resumo_do_dia(dataset, dt)
        print("\n=== dt=%s (horario de Sao Paulo, 12h-19h) ===" % dt)
        if r is None:
            print("sem dados nessa faixa")
        else:
            print(r.to_string())


if __name__ == "__main__":
    main()
# Ajuda a escolher a tarde do mapa: conta, por dia e por hora (horario de SP), os pontos de GPS
# da Silver, os onibus diferentes e quantos intervalos de 5 min tem dados (12 = hora completa).
# So le arquivos Parquet e imprime na tela. NAO grava nada.
# Uso: docker compose run --rm tools python scripts/inspect_afternoon.py
import os

import pandas as pd
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")
SP = "America/Sao_Paulo"
HORAS = range(12, 20)  # 12h ate 19h59


def resumo_do_dia(dataset, dt):
    t = dataset.to_table(columns=["gps_ts", "vehicle_id", "line_code"], filter=ds.field("dt") == dt)
    if t.num_rows == 0:
        return None
    df = t.to_pandas()
    local = pd.to_datetime(df["gps_ts"], utc=True).dt.tz_convert(SP)
    df["hora"] = local.dt.hour
    df["bloco5"] = local.dt.floor("5min")
    df = df[df["hora"].isin(HORAS)]
    if df.empty:
        return None
    g = df.groupby("hora")
    return pd.DataFrame({
        "pontos": g.size(),
        "onibus": g["vehicle_id"].nunique(),
        "linhas": g["line_code"].nunique(),
        "blocos_5min": g["bloco5"].nunique(),
    })


def main():
    path = os.path.join(DATA, "silver", "positions")
    if not os.path.isdir(path):
        print("silver de posicao ainda nao existe")
        return
    dataset = ds.dataset(path, format="parquet", partitioning="hive")
    dias = sorted(set(dataset.to_table(columns=["dt"])["dt"].to_pylist()))
    print("dias na silver:", dias)
    for dt in dias:
        r = resumo_do_dia(dataset, dt)
        print("\n=== dt=%s (horario de Sao Paulo, 12h-19h) ===" % dt)
        if r is None:
            print("sem dados nessa faixa")
        else:
            print(r.to_string())


if __name__ == "__main__":
    main()
