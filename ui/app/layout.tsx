import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "NASA Log ETL",
  description: "Multi-pipeline ETL and reporting for the NASA web server logs: MongoDB, Hive, Pig and MapReduce.",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body className="antialiased" style={{ margin: 0 }}>
        {children}
      </body>
    </html>
  );
}
