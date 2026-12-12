"""Plotly football pitch in StatsBomb coordinates (120 x 80, y downwards),
drawn as a dark green, striped pitch with white markings."""
from __future__ import annotations

import plotly.graph_objects as go

LINE = "rgba(255,255,255,0.55)"
GRASS = "#14532f"
GRASS_ALT = "#175e35"


def pitch(half: bool = False, height: int = 460) -> go.Figure:
    fig = go.Figure()
    x0 = 60 if half else 0
    # mowing stripes (purely decorative background, no data)
    for i, sx in enumerate(range(0, 120, 10)):
        if sx + 10 <= x0:
            continue
        fig.add_shape(type="rect", x0=max(sx, x0), x1=sx + 10, y0=0, y1=80, line=dict(width=0),
                      fillcolor=GRASS if i % 2 == 0 else GRASS_ALT, layer="below")
    shapes = [
        dict(type="rect", x0=x0, y0=0, x1=120, y1=80),
        dict(type="rect", x0=102, y0=18, x1=120, y1=62), dict(type="rect", x0=114, y0=30, x1=120, y1=50),
        dict(type="rect", x0=120, y0=36, x1=122, y1=44),
        dict(type="line", x0=60, y0=0, x1=60, y1=80),
        dict(type="path", path="M 102 32 Q 97 40 102 48"),
    ]
    if not half:
        shapes += [dict(type="circle", x0=50, y0=30, x1=70, y1=50),
                   dict(type="rect", x0=0, y0=18, x1=18, y1=62), dict(type="rect", x0=0, y0=30, x1=6, y1=50),
                   dict(type="rect", x0=-2, y0=36, x1=0, y1=44), dict(type="path", path="M 18 32 Q 23 40 18 48")]
    else:
        shapes.append(dict(type="path", path="M 60 30 A 10 10 0 0 1 60 50"))
    for s in shapes:
        fig.add_shape(**s, line=dict(color=LINE, width=1.6), layer="below")
    fig.add_trace(go.Scatter(x=[108], y=[40], mode="markers", marker=dict(size=4, color=LINE),
                             hoverinfo="skip", showlegend=False))
    fig.update_xaxes(range=[x0 - 2, 123], visible=False, constrain="domain")
    fig.update_yaxes(range=[82, -2], visible=False, scaleanchor="x", scaleratio=1, constrain="domain")
    fig.update_layout(height=height, margin=dict(l=6, r=6, t=48, b=6), plot_bgcolor="rgba(0,0,0,0)",
                      showlegend=True, legend=dict(orientation="h", yanchor="bottom", y=1.0, x=0))
    return fig
