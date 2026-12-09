import type { CapacitorConfig } from '@capacitor/cli'

const config: CapacitorConfig = {
  appId: 'app.forma.training',
  appName: 'Spotter',
  webDir: 'dist',
  android: {
    backgroundColor: '#100e0d',
  },
  plugins: {
    SplashScreen: {
      launchShowDuration: 600,
      backgroundColor: '#100e0d',
      showSpinner: false,
      androidScaleType: 'CENTER_CROP',
    },
    LocalNotifications: {
      smallIcon: 'ic_stat_forma',
      iconColor: '#468de5',
    },
  },
}

export default config
