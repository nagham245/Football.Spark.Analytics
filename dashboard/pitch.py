"""Plotly football pitch in StatsBomb coordinates (120 x 80, y downwards)."""
from __future__ import annotations

import plotly.graph_objects as go

LINE = "#9aa5b1"


def pitch(half: bool = False, height: int = 460) -> go.Figure:
    fig = go.Figure()
    x0 = 60 if half else 0
    shapes = [
        dict(type="rect", x0=x0, y0=0, x1=120, y1=80),
        dict(type="rect", x0=102, y0=18, x1=120, y1=62), dict(type="rect", x0=114, y0=30, x1=120, y1=50),
        dict(type="rect", x0=120, y0=36, x1=122, y1=44),
        dict(type="circle", x0=50, y0=30, x1=70, y1=50) if not half else None,
        dict(type="line", x0=60, y0=0, x1=60, y1=80),
    ]
    if not half:
        shapes += [dict(type="rect", x0=0, y0=18, x1=18, y1=62), dict(type="rect", x0=0, y0=30, x1=6, y1=50),
                   dict(type="rect", x0=-2, y0=36, x1=0, y1=44)]
    for s in shapes:
        if s:
            fig.add_shape(**s, line=dict(color=LINE, width=1.5), layer="below")
    fig.update_xaxes(range=[x0 - 2, 123], visible=False)
    fig.update_yaxes(range=[82, -2], visible=False, scaleanchor="x", scaleratio=1)
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=30, b=10), plot_bgcolor="white",
                      showlegend=True, legend=dict(orientation="h", y=-0.02))
    return fig
