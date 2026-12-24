import "@fontsource-variable/manrope";
import "./style.css";
export const metadata = {
  title: "Blinkut • Bengaluru Festival Drop",
  description: "Shop the live festival sale at 500 Bengaluru stores.",
};
export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
