const palettes = [
  ["#fee1ca", "#d04b28", "#fff4da", "#ffe1af"],
  ["#fff0be", "#bc451b", "#ffb51c", "#dd600e"],
  ["#d9f0e5", "#00685c", "#ffcd5b", "#da8622"],
  ["#f5ddea", "#a33158", "#ffb4bb", "#e97784"],
  ["#e3e5fa", "#5940b5", "#cfdd80", "#91ae4b"],
  ["#faedce", "#a86112", "#ffe998", "#eaac3b"],
];

export function Box({ index, name }: { index: number; name: string }) {
  const [bg, ink, light, dark] = palettes[index % 6];
  const id = "sweet" + index;
  return (
    <div className="art" style={{ background: bg }}>
      <svg viewBox="0 0 240 170" aria-hidden>
        <defs>
          <radialGradient id={id} cx=".32" cy=".25" r=".78">
            <stop stopColor={light} />
            <stop offset=".8" stopColor={dark} />
            <stop offset="1" stopColor={ink} />
          </radialGradient>
          <filter id={id + "blur"}>
            <feGaussianBlur stdDeviation="5" />
          </filter>
        </defs>
        <ellipse
          cx="123"
          cy="138"
          rx="81"
          ry="10"
          fill={ink}
          opacity=".23"
          filter={"url(#" + id + "blur)"}
        />
        <g transform={"rotate(" + (index % 2 ? -6 : 5) + " 120 80)"}>
          <path d="M47 37l15 -10h139l-15 10z" fill={dark} />
          <path d="M186 37l15 -10v95l-15 10z" fill={ink} />
          <path d="M186 37l15 -10v95l-15 10z" opacity=".28" />
          <rect x="47" y="37" width="139" height="95" fill={ink} />
          <rect
            x="52"
            y="42"
            width="129"
            height="85"
            fill="none"
            stroke="#ffe298"
          />
          {[0, 1, 2, 3].map((i) => (
            <g
              key={i}
              transform={
                "translate(" +
                (i % 2 ? 181 : 52) +
                " " +
                (i < 2 ? 42 : 127) +
                ") scale(" +
                (i % 2 ? -1 : 1) +
                " " +
                (i < 2 ? 1 : -1) +
                ")"
              }
              fill="none"
              stroke="#ffdf90"
            >
              {[6, 11, 16, 21].map((r) => (
                <circle
                  key={r}
                  r={r}
                  strokeDasharray={r === 16 ? "2 2" : ""}
                  clipPath="inset(50% 0 0 50%)"
                />
              ))}
            </g>
          ))}
          <g textAnchor="middle" fill="#fff5ce">
            <text
              x="116"
              y="61"
              fontWeight="800"
              fontSize="9"
              letterSpacing="2"
            >
              BLINKUT
            </text>
            <text
              x="116"
              y="87"
              fontFamily="Georgia,serif"
              fontStyle="italic"
              fontSize={name.length > 13 ? 14 : 17}
            >
              {name}
            </text>
            <path d="M92 99h19l5 4 5 -4h19" fill="none" stroke="currentColor" />
            <text x="116" y="118" fontSize="6" letterSpacing="2">
              FESTIVAL EDITION
            </text>
          </g>
        </g>
        {Array.from({ length: index < 10 ? 3 : 7 }, (_, i) => (
          <g
            key={i}
            transform={
              "translate(" +
              (index < 10 ? 152 + i * 23 : 140 + i * 11) +
              " " +
              (i === 1 ? 119 : 134 + (i % 2) * 6) +
              ") rotate(" +
              (((i * 47) % 80) - 30) +
              ")"
            }
            fill={"url(#" + id + ")"}
          >
            {index >= 10 ? (
              <ellipse rx="11" ry="6" />
            ) : index % 2 === 0 ? (
              <path d="M-20 0L0 -13 20 0V7L0 20 -20 7Z" />
            ) : (
              <circle r="16" />
            )}
            {index < 10 && (
              <>
                <path d="M-5 0q2 -10 9 -7Q1 -1 -5 0" fill="#64822f" />
                <path d="M-1 -1l9 4" stroke="#ffecce" strokeWidth="2" />
              </>
            )}
          </g>
        ))}
      </svg>
    </div>
  );
}

export function Rangoli() {
  return (
    <svg viewBox="-180 -180 360 360" className="flower" aria-hidden>
      {[155, 132, 112, 78].map((r) => (
        <circle
          r={r}
          key={r}
          stroke="#ffc876"
          strokeWidth={r === 155 ? 4 : 1}
          strokeDasharray={r === 155 ? "2 9" : ""}
          fill="none"
        />
      ))}
      {Array.from({ length: 16 }, (_, i) => (
        <g key={i} transform={"rotate(" + i * 22.5 + ")"}>
          <path
            d="M0 -18Q-38 -78 0 -145Q38 -78 0 -18"
            fill={i % 2 ? "#ff8953" : "#ffbe4b"}
            stroke="#372193"
            strokeWidth="3"
          />
          <path d="M0 -64Q-15 -94 0 -125Q15 -94 0 -64" fill="#ed483e" />
          <path
            d="M0 -6Q-30 -44 0 -90Q30 -44 0 -6"
            fill="#ffdd91"
            stroke="#38218b"
            strokeWidth="2"
          />
          <circle cy="-65" r="5" fill="#fa6343" />
        </g>
      ))}
      <circle r="35" fill="#fa5736" stroke="#371890" strokeWidth="4" />
      <circle
        r="26"
        fill="#ffca43"
        stroke="white"
        strokeDasharray="2 5"
        strokeWidth="3"
      />
    </svg>
  );
}
